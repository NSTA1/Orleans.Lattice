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
#>
[CmdletBinding()]
param(
	[Parameter(Mandatory)] [string] $RunDir,
	[double] $SteadyFromSec = 15,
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
		}
	}
}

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
}
