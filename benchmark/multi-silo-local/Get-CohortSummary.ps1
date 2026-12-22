<#
.SYNOPSIS
	Summarises one local multi-silo cohort directory written by run-cohort.ps1.

.DESCRIPTION
	Reads producer.log, silo-*.log and stats.csv and returns one object:

	- throughput: completed keys / active seconds, from the producer's FINAL
	  line (the Layer 3 completed-work definition, never a per-second mean);
	- instruments: for every [phaseA] (instrument, phase) pair, merged across
	  silos over the steady window (t >= -SteadyFromSec): call count, mean, the
	  count-weighted p50, the worst p99, and 'busy' - the summed duration
	  divided by the observed wall-clock, i.e. the average number of such
	  operations in progress at once (Little's law), cluster-wide;
	- cpu: mean and peak CPU% per container role while the producer ran.

	The estate scenario (#6917) adds, when its lines are present:

	- latency: the producer's read-/write-latency-final lines (per-call client
	  latency of the main workload);
	- estate: the estate build line, the probe's final quantiles per op and
	  outcome (ok, all), its failures by class and its issued/shed totals;
	- storage: [silo:storage] census windows merged across silos per
	  account, table, operation and source (count, errors, calls >= 10 s,
	  count-weighted p50, worst window p99 and max), cut to the estate's
	  measured window when the producer bracketed it;
	- counters: every [silo:metrics] counter matching -CounterPattern,
	  summed across silos: its final total, and its growth inside the
	  measured window ('measured'); a histogram (count) also carries the sum
	  of its values inside the window ('measuredSum') and its run-wide 'max';
	- census: the last [await-diag] census count per name, summed across silos;
	- structural: the structural scenario's (#6947) latency per operation, failures by
	  class, throughput and leaf sizes; the grain-state calls inside the window by grain
	  type and operation, per batch and per range delete; and the [silo:region] windows
	  merged across silos (count-weighted p50, worst window p99 and max);
	- siloFaults: silo log lines naming an activation timeout, a WAL flush
	  timeout or a saturation refusal, per kind.
#>
[CmdletBinding()]
param(
	[Parameter(Mandatory)] [string] $RunDir,
	[double] $SteadyFromSec = 15,
	# [silo:metrics] counter keys (BENCH_METRICS_DUMP_SEC) reported under
	# 'counters', summed across silos: background maintenance and activation
	# health for the estate scenario (#6917).
	[string] $CounterPattern = 'estate\.|wal\.gc\.|storage\.usage|compaction|activation|replay\.permit|provider\.retry|provider\.phase2\.commit\.timeouts|snapshot|deactivation|starvation',
	[string[]] $Instruments = @(
		'set_many.duration', 'set_many.stage.duration',
		'shard_root.set_many.local_apply.duration', 'shard_root.set_many.leaf_rpc.duration',
		'leaf.commit.duration', 'leaf.commit.in_flight',
		'wal.shard.dispatch.duration', 'wal.shard.dispatch.entries',
		'wal.append.provider.duration', 'wal.append.batch_entries', 'wal.append.in_flight', 'wal.append.queue_depth',
		'wal.append.turn_wait', 'provider.commit.duration', 'provider.phase2.batch_size',
		'wal.writer.partition.pending_appends', 'wal.writer.append.admission_wait')
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$meta = Get-Content (Join-Path $RunDir 'meta.json') -Raw | ConvertFrom-Json
$producer = Get-Content (Join-Path $RunDir 'producer.log') -ErrorAction SilentlyContinue

$final = $producer | Where-Object { $_ -match '\] FINAL ops=' } | Select-Object -Last 1
$ops = $null; $failed = $null; $active = $null; $unresolved = $null
if ($final) {
	$ops = [double](([regex]::Match($final, 'ops=([\d,]+)')).Groups[1].Value -replace ',', '')
	$failed = [double](([regex]::Match($final, 'failed=([\d,]+)')).Groups[1].Value -replace ',', '')
	$active = [double](([regex]::Match($final, 'active=([\d.]+)s')).Groups[1].Value)
	$unresolved = [double](([regex]::Match($final, 'unresolved=([\d,]+)')).Groups[1].Value -replace ',', '')
}

$rows = @{}
$windows = @{}
$cadence = 10.0
foreach ($log in Get-ChildItem (Join-Path $RunDir 'silo-*.log')) {
	foreach ($line in Get-Content $log) {
		if ($line -match '\[phaseA\] reporter enabled cadence=(\d+)s') { $cadence = [double]$Matches[1]; continue }
		$m = [regex]::Match($line, '\[phaseA\] t=([\d.]+)s instrument=(\S+) tree=(\S+) shard=(\S+) phase=(\S+) status=(\S+) count=(\d+)(?: sum=([\d.]+) min=[\d.]+ p50=([\d.]+) p75=[\d.]+ p90=[\d.]+ p99=([\d.]+) max=([\d.]+))?')
		if (-not $m.Success) { continue }
		$t = [double]$m.Groups[1].Value
		if ($t -lt $SteadyFromSec) { continue }
		$inst = $m.Groups[2].Value
		if ($inst -notin $Instruments) { continue }
		if ($m.Groups[3].Value -like '_lattice*') { continue }
		$windows["$($log.Name)|$t"] = $true
		$key = "$inst|$($m.Groups[5].Value)"
		if (-not $rows.ContainsKey($key)) {
			$rows[$key] = [pscustomobject]@{ instrument = $inst; phase = $m.Groups[5].Value; count = 0.0; sum = 0.0; p50w = 0.0; p99 = 0.0; max = 0.0 }
		}
		$r = $rows[$key]
		$c = [double]$m.Groups[7].Value
		$r.count += $c
		if ($m.Groups[8].Success) {
			$r.sum += [double]$m.Groups[8].Value
			$r.p50w += $c * [double]$m.Groups[9].Value
			$r.p99 = [Math]::Max($r.p99, [double]$m.Groups[10].Value)
			$r.max = [Math]::Max($r.max, [double]$m.Groups[11].Value)
		}
	}
}

# Observed silo-seconds: one cadence window per distinct (silo, t) line group.
$siloWindows = $windows.Count
$siloCount = [Math]::Max(1, [int]$meta.siloCount)
$wallSec = if ($siloWindows -gt 0) { $siloWindows * $cadence / $siloCount } else { 0 }

$instrumentRows = foreach ($r in ($rows.Values | Sort-Object instrument, phase)) {
	[pscustomobject]@{
		instrument = $r.instrument
		phase = $r.phase
		count = [long]$r.count
		meanMs = if ($r.count -gt 0 -and $r.sum -gt 0) { [Math]::Round($r.sum / $r.count, 3) } else { $null }
		p50Ms = if ($r.count -gt 0) { [Math]::Round($r.p50w / $r.count, 3) } else { $null }
		p99Ms = [Math]::Round($r.p99, 3)
		busy = if ($wallSec -gt 0 -and $r.sum -gt 0) { [Math]::Round($r.sum / ($wallSec * 1000.0), 2) } else { $null }
	}
}

function ConvertTo-MiB([string] $s) {
	$m = [regex]::Match($s, '^([\d.]+)\s*([KMG]i?B)')
	if (-not $m.Success) { return 0.0 }
	$v = [double]$m.Groups[1].Value
	switch -Regex ($m.Groups[2].Value) { '^K' { $v / 1024 } '^M' { $v } '^G' { $v * 1024 } }
}

$cpu = @()
$statsPath = Join-Path $RunDir 'stats.csv'
if (Test-Path $statsPath) {
	$samples = Import-Csv $statsPath | Where-Object { $_.cpu -match '^[\d.]+$' }
	$prefixLength = ([string]$meta.run).Length + 1
	$cpu = foreach ($g in ($samples | Group-Object { $_.name.Substring([Math]::Min($prefixLength, $_.name.Length)) })) {
		$values = @($g.Group | ForEach-Object { [double]$_.cpu })
		[pscustomobject]@{
			container = $g.Name
			meanCpu = [Math]::Round(($values | Measure-Object -Average).Average, 1)
			peakCpu = [Math]::Round(($values | Measure-Object -Maximum).Maximum, 1)
			# docker stats memory, e.g. '812.4MiB' or '1.21GiB', in MiB.
			meanMemMiB = [Math]::Round((($g.Group | ForEach-Object { ConvertTo-MiB $_.mem }) | Measure-Object -Average).Average, 0)
			peakMemMiB = [Math]::Round((($g.Group | ForEach-Object { ConvertTo-MiB $_.mem }) | Measure-Object -Maximum).Maximum, 0)
		}
	}
}

$quantiles = 'count=([\d,]+) p50Ms=([\d.]+) p95Ms=([\d.]+) p99Ms=([\d.]+)(?: p999Ms=([\d.]+))? maxMs=([\d.]+)'
function ConvertTo-Quantiles([System.Text.RegularExpressions.Match] $m, [int] $first) {
	[pscustomobject]@{
		count = [long]($m.Groups[$first].Value -replace ',', '')
		p50Ms = [double]$m.Groups[$first + 1].Value
		p95Ms = [double]$m.Groups[$first + 2].Value
		p99Ms = [double]$m.Groups[$first + 3].Value
		p999Ms = if ($m.Groups[$first + 4].Success) { [double]$m.Groups[$first + 4].Value } else { $null }
		maxMs = [double]$m.Groups[$first + 5].Value
	}
}

$latency = foreach ($line in $producer) {
	$m = [regex]::Match($line, "\] (read|write)-latency-final window=(\w+) unit=(\w+) $quantiles")
	if ($m.Success) {
		$q = ConvertTo-Quantiles $m 4
		$q | Add-Member -NotePropertyMembers @{ op = $m.Groups[1].Value; window = $m.Groups[2].Value; unit = $m.Groups[3].Value } -PassThru
	}
}

$estate = $null
$estateBuild = $producer | Where-Object { $_ -match '\] estate-build trees=' } | Select-Object -Last 1
if ($estateBuild) {
	$probe = foreach ($line in $producer) {
		$m = [regex]::Match($line, "\] estate-probe-final op=(\w+) outcome=(\w+) window=(\w+) $quantiles")
		if ($m.Success) {
			$q = ConvertTo-Quantiles $m 4
			$q | Add-Member -NotePropertyMembers @{ op = $m.Groups[1].Value; outcome = $m.Groups[2].Value; window = $m.Groups[3].Value } -PassThru
		}
	}
	$failures = foreach ($line in $producer) {
		$m = [regex]::Match($line, '\] estate-probe-failures op=(\w+) class=(\S+) count=(\d+)')
		if ($m.Success) { [pscustomobject]@{ op = $m.Groups[1].Value; class = $m.Groups[2].Value; count = [long]$m.Groups[3].Value } }
	}
	$estate = [pscustomobject]@{
		build = ($estateBuild -replace '^.*\] estate-build ', '')
		probeSummary = (($producer | Where-Object { $_ -match '\] estate-probe-summary ' } | Select-Object -Last 1) -replace '^.*\] estate-probe-summary ', '')
		probe = @($probe)
		failures = @($failures)
	}
}

$storageRows = @{}
$regionRows = @{}
$counterTotals = @{}
$gaugeRows = @{}
$counterMeasured = @{}
$histSum = @{}
$histMax = @{}
$censusTotals = @{}
$siloFaults = [ordered]@{ shardActivationTimeout = 0; walFlushTimeout = 0; saturated = 0 }

# The producer brackets the measured window with utc stamps; storage windows
# and counter deltas are cut to it. Without them the whole run counts.
function Get-ProducerUtc([string] $pattern) {
	$line = $producer | Where-Object { $_ -match $pattern } | Select-Object -Last 1
	if ($line -and $line -match 'utc=(\S+)') { [DateTime]::Parse($Matches[1], [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::RoundtripKind) } else { $null }
}
$measureStart = Get-ProducerUtc '\] measure-start utc='
$measureEnd = Get-ProducerUtc '\] measure-end utc='
function ConvertFrom-Utc([string] $s) { [DateTime]::Parse($s, [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::RoundtripKind) }

foreach ($log in Get-ChildItem (Join-Path $RunDir 'silo-*.log')) {
	$lastCounter = @{}
	$baseCounter = @{}
	$endCounter = @{}
	$lastHist = @{}
	$baseHist = @{}
	$endHist = @{}
	$lastCensus = @{}
	$siloGauges = @{}
	foreach ($line in Get-Content $log) {
		if ($line.StartsWith('[silo:storage] ')) {
			$m = [regex]::Match($line, ' utc=(\S+) (acct=\S+ table=\S+ op=\S+ src=\S+) count=(\d+) err=(\d+) slow=(\d+) p50Ms=([\d.]+) p99Ms=([\d.]+) maxMs=([\d.]+)')
			if (-not $m.Success) { continue }
			$utc = ConvertFrom-Utc $m.Groups[1].Value
			if (($measureStart -and $utc -le $measureStart) -or ($measureEnd -and $utc -gt $measureEnd)) { continue }
			$key = $m.Groups[2].Value
			if (-not $storageRows.ContainsKey($key)) { $storageRows[$key] = [pscustomobject]@{ series = $key; count = 0L; err = 0L; slow = 0L; p50w = 0.0; p99Ms = 0.0; maxMs = 0.0 } }
			$r = $storageRows[$key]
			$c = [long]$m.Groups[3].Value
			$r.count += $c; $r.err += [long]$m.Groups[4].Value; $r.slow += [long]$m.Groups[5].Value
			$r.p50w += $c * [double]$m.Groups[6].Value
			$r.p99Ms = [Math]::Max($r.p99Ms, [double]$m.Groups[7].Value)
			$r.maxMs = [Math]::Max($r.maxMs, [double]$m.Groups[8].Value)
			continue
		}
		if ($line.StartsWith('[silo:region] ')) {
			$m = [regex]::Match($line, ' utc=(\S+) region=(\S+) count=(\d+) p50Ms=([\d.]+) p99Ms=([\d.]+) maxMs=([\d.]+)')
			if (-not $m.Success) { continue }
			$utc = ConvertFrom-Utc $m.Groups[1].Value
			if (($measureStart -and $utc -le $measureStart) -or ($measureEnd -and $utc -gt $measureEnd)) { continue }
			$key = $m.Groups[2].Value
			if (-not $regionRows.ContainsKey($key)) { $regionRows[$key] = [pscustomobject]@{ region = $key; count = 0L; p50w = 0.0; p99Ms = 0.0; maxMs = 0.0 } }
			$r = $regionRows[$key]
			$r.count += [long]$m.Groups[3].Value
			$r.p50w += [long]$m.Groups[3].Value * [double]$m.Groups[4].Value
			$r.p99Ms = [Math]::Max($r.p99Ms, [double]$m.Groups[5].Value)
			$r.maxMs = [Math]::Max($r.maxMs, [double]$m.Groups[6].Value)
			continue
		}
		if ($line.StartsWith('[silo:metrics] ')) {
			$m = [regex]::Match($line, '(?: utc=(\S+))? key=(\S+) total=([\d.]+)(?: sum=([\d.]+) max=([\d.]+))?')
			if (-not $m.Success -or $m.Groups[2].Value -notmatch $CounterPattern) { continue }
			$k = $m.Groups[2].Value
			$v = [double]$m.Groups[3].Value
			$lastCounter[$k] = $v
			$h = if ($m.Groups[4].Success) { @([double]$m.Groups[4].Value, [double]$m.Groups[5].Value) } else { $null }
			if ($h) { $lastHist[$k] = $h }
			if ($m.Groups[1].Success) {
				$utc = ConvertFrom-Utc $m.Groups[1].Value
				if ($measureStart -and $utc -le $measureStart) { $baseCounter[$k] = $v; if ($h) { $baseHist[$k] = $h } }
				if (-not $measureEnd -or $utc -le $measureEnd) { $endCounter[$k] = $v; if ($h) { $endHist[$k] = $h } }
			}
			continue
		}
		if ($line.StartsWith('[silo:gauge] ')) {
			$m = [regex]::Match($line, ' utc=(\S+) key=(\S+) value=([\d.]+)')
			if ($m.Success) {
				$utc = ConvertFrom-Utc $m.Groups[1].Value
				if ((-not $measureStart -or $utc -gt $measureStart) -and (-not $measureEnd -or $utc -le $measureEnd)) {
					$gk = $m.Groups[2].Value
					if (-not $siloGauges.ContainsKey($gk)) { $siloGauges[$gk] = [System.Collections.Generic.List[double]]::new() }
					$siloGauges[$gk].Add([double]$m.Groups[3].Value)
				}
			}
			continue
		}
		if ($line.StartsWith('[await-diag] state=census ')) {
			$m = [regex]::Match($line, ' region=(\S+) .* count=(\d+)')
			if ($m.Success) { $lastCensus[$m.Groups[1].Value] = [long]$m.Groups[2].Value }
			continue
		}
		if ($line -match 'ShardActivationTimeoutException') { $siloFaults.shardActivationTimeout++ }
		if ($line -match 'WalFlushTimeout') { $siloFaults.walFlushTimeout++ }
		if ($line -match 'LatticeSaturatedException') { $siloFaults.saturated++ }
	}
	foreach ($k in $lastCounter.Keys) {
		$counterTotals[$k] = $(if ($counterTotals.ContainsKey($k)) { $counterTotals[$k] } else { 0 }) + $lastCounter[$k]
		# A series first printed after the window closed had not moved inside it.
		$atEnd = if ($endCounter.ContainsKey($k)) { $endCounter[$k] } elseif ($measureEnd) { 0 } else { $lastCounter[$k] }
		$atStart = if ($baseCounter.ContainsKey($k)) { $baseCounter[$k] } else { 0 }
		$counterMeasured[$k] = $(if ($counterMeasured.ContainsKey($k)) { $counterMeasured[$k] } else { 0 }) + ($atEnd - $atStart)
		if ($lastHist.ContainsKey($k)) {
			$hEnd = if ($endHist.ContainsKey($k)) { $endHist[$k] } elseif ($measureEnd) { @(0, 0) } else { $lastHist[$k] }
			$hStart = if ($baseHist.ContainsKey($k)) { $baseHist[$k][0] } else { 0 }
			$histSum[$k] = $(if ($histSum.ContainsKey($k)) { $histSum[$k] } else { 0 }) + ($hEnd[0] - $hStart)
			$histMax[$k] = [Math]::Max($(if ($histMax.ContainsKey($k)) { $histMax[$k] } else { 0 }), $lastHist[$k][1])
		}
	}
	# A gauge's samples inside the window, per silo; the cluster figure sums the silos' means and maxima.
	foreach ($gk in $siloGauges.Keys) {
		$vals = $siloGauges[$gk]
		if (-not $gaugeRows.ContainsKey($gk)) { $gaugeRows[$gk] = [pscustomobject]@{ key = $gk; meanSum = 0.0; maxSum = 0.0; samples = 0 } }
		$gaugeRows[$gk].meanSum += ($vals | Measure-Object -Average).Average
		$gaugeRows[$gk].maxSum += ($vals | Measure-Object -Maximum).Maximum
		$gaugeRows[$gk].samples += $vals.Count
	}
	foreach ($k in $lastCensus.Keys) { $censusTotals[$k] = $(if ($censusTotals.ContainsKey($k)) { $censusTotals[$k] } else { 0 }) + $lastCensus[$k] }
}
$storage = foreach ($r in ($storageRows.Values | Sort-Object series)) {
	[pscustomobject]@{
		series = $r.series; count = $r.count; err = $r.err; slow = $r.slow
		p50Ms = if ($r.count -gt 0) { [Math]::Round($r.p50w / $r.count, 1) } else { $null }
		p99Ms = $r.p99Ms; maxMs = $r.maxMs
	}
}
$structural = $null
$structuralSummary = $producer | Where-Object { $_ -match '\] structural-summary ' } | Select-Object -Last 1
if ($structuralSummary) {
	# name=value tokens of a producer line, numbers as numbers.
	function ConvertFrom-Tokens([string] $line) {
		$row = [ordered]@{}
		foreach ($t in [regex]::Matches($line, '(\w+)=(\S+)')) {
			$number = 0.0
			$row[$t.Groups[1].Value] = if ([double]::TryParse($t.Groups[2].Value, [Globalization.NumberStyles]::Float, [Globalization.CultureInfo]::InvariantCulture, [ref]$number)) { $number } else { $t.Groups[2].Value }
		}
		[pscustomobject]$row
	}
	$operations = @($producer | Where-Object { $_ -match '\] structural-final ' } | ForEach-Object { ConvertFrom-Tokens $_ })
	$batches = ($operations | Where-Object op -eq 'batch' | Select-Object -First 1)
	$deletes = ($operations | Where-Object op -eq 'range-delete' | Select-Object -First 1)
	$stateCalls = foreach ($g in ($storage | Where-Object series -match ' table=state ' | Group-Object { $_.series -replace '^.* op=(\S+) src=(\S+)$', '$2 $1' })) {
		$name, $op = $g.Name -split ' '
		$calls = ($g.Group | Measure-Object count -Sum).Sum
		[pscustomobject]@{
			grainType = $name; op = $op; count = $calls
			perBatch = if ($batches -and $batches.total) { [Math]::Round($calls / $batches.total, 3) } else { $null }
			perRangeDelete = if ($deletes -and $deletes.total) { [Math]::Round($calls / $deletes.total, 3) } else { $null }
		}
	}
	$structural = [pscustomobject]@{
		summary = ConvertFrom-Tokens $structuralSummary
		operations = $operations
		failures = @($producer | Where-Object { $_ -match '\] structural-failures ' } | ForEach-Object { ConvertFrom-Tokens $_ })
		leaves = $producer | Where-Object { $_ -match '\] structural-leaves ' } | Select-Object -Last 1 | ForEach-Object { ConvertFrom-Tokens $_ }
		stateCalls = @($stateCalls)
		regions = @($regionRows.Values | Sort-Object region | ForEach-Object { [pscustomobject]@{ region = $_.region; count = $_.count; p50Ms = [Math]::Round($_.p50w / $_.count, 3); p99Ms = $_.p99Ms; maxMs = $_.maxMs } })
	}
}
$counters = foreach ($k in ($counterTotals.Keys | Sort-Object)) {
	# A histogram also carries its measured-window sum and its run-wide maximum.
	[pscustomobject]@{ key = $k; total = $counterTotals[$k]; measured = $counterMeasured[$k]; measuredSum = $histSum[$k]; max = $histMax[$k] }
}
$census = foreach ($k in ($censusTotals.Keys | Sort-Object)) { [pscustomobject]@{ name = $k; count = $censusTotals[$k] } }
[pscustomobject]@{
	run = $meta.run
	siloCount = $meta.siloCount
	imageTag = $meta.imageTag
	revision = $meta.revision
	workloadMode = $meta.workloadMode
	offeredKeysPerSec = $meta.offeredKeysPerSec
	opsCompleted = $ops
	failedKeys = $failed
	unresolvedKeys = $unresolved
	activeSec = $active
	throughput = if ($ops -and $active) { [Math]::Round($ops / $active, 0) } else { $null }
	finalLine = $final
	observedWallSec = $wallSec
	instruments = @($instrumentRows)
	cpu = @($cpu)
	latency = @($latency)
	estate = $estate
	structural = $structural
	storage = @($storage)
	counters = @($counters)
	census = @($census)
	measureStartUtc = $measureStart
	measureEndUtc = $measureEnd
	gauges = @($gaugeRows.Values | Sort-Object key)
	siloFaults = [pscustomobject]$siloFaults
}
