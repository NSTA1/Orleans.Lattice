<#
	Silo-side resource telemetry for Layer 3 cohorts: the silo app's Azure
	Monitor CPU (UsageNanoCores) and memory (WorkingSetBytes) for the cohort's
	revision, reduced to one '[silo-resources]' line appended to the cohort log.

	Each metric is read at one-minute grain with the Maximum aggregation, split
	by pod, and reduced to the busiest pod per minute, so the series is the
	per-minute peak of any one replica (the figure that bounds a replica's
	headroom against its CPU and memory allocation). Consumers slice the series
	to a window (a tree-size rung, say) and take its peak.

	Pure functions only (no az calls), so Test-Layer3SiloResources.ps1 can pin
	the parsing and reduction against literal fixtures. The az fetch lives in
	aca-common.ps1 (Get-AcaSiloResourceMetricsLine). Dot-sourced by
	aca-common.ps1 and tree-size-report.ps1.
#>

Set-StrictMode -Version Latest

function ConvertTo-SiloResourceMinute {
	<#
	.SYNOPSIS
		A metric point's timestamp as a culture-free UTC minute key
		('yyyy-MM-ddTHH:mm').
	#>
	[CmdletBinding()] param([AllowNull()] $Value)
	$inv = [System.Globalization.CultureInfo]::InvariantCulture
	$dto = if ($Value -is [datetime]) { [datetimeoffset]$Value.ToUniversalTime() }
		elseif ($Value -is [datetimeoffset]) { $Value }
		else { [datetimeoffset]::Parse([string]$Value, $inv, [System.Globalization.DateTimeStyles]::AssumeUniversal) }
	return $dto.UtcDateTime.ToString('yyyy-MM-ddTHH:mm', $inv)
}

function ConvertFrom-SiloResourceMetricsResponse {
	<#
	.SYNOPSIS
		Reduce `az monitor metrics list --metrics UsageNanoCores WorkingSetBytes
		--aggregation Maximum --interval PT1M --filter "... podName eq '*'" -o json`
		to two per-minute series: the busiest pod's CPU in cores and its working
		set in bytes.
	.OUTPUTS
		Hashtable: Cpu and Mem, each a sorted dictionary of UTC minute
		'yyyy-MM-ddTHH:mm' to that minute's maximum across pods. Minutes with no
		reported point are absent, never zero.
	#>
	[CmdletBinding()] param([Parameter(Mandatory)][AllowEmptyString()][string] $Json)
	$cpu = [System.Collections.Generic.SortedDictionary[string, double]]::new([System.StringComparer]::Ordinal)
	$mem = [System.Collections.Generic.SortedDictionary[string, double]]::new([System.StringComparer]::Ordinal)
	if (-not [string]::IsNullOrWhiteSpace($Json)) {
		$doc = $Json | ConvertFrom-Json
		foreach ($metric in @($doc.value)) {
			$name = [string]$metric.name.value
			$target = switch ($name) { 'UsageNanoCores' { $cpu } 'WorkingSetBytes' { $mem } default { $null } }
			if ($null -eq $target) { continue }
			$scale = if ($name -eq 'UsageNanoCores') { 1e-9 } else { 1.0 }
			foreach ($ts in @($metric.timeseries)) {
				foreach ($p in @($ts.data)) {
					if ($null -eq $p -or -not ($p.PSObject.Properties.Name -contains 'maximum') -or $null -eq $p.maximum) { continue }
					try { $minute = ConvertTo-SiloResourceMinute $p.timeStamp; $v = [double]$p.maximum * $scale } catch { continue }
					$prior = 0.0
					if (-not $target.TryGetValue($minute, [ref]$prior) -or $v -gt $prior) { $target[$minute] = $v }
				}
			}
		}
	}
	return @{ Cpu = $cpu; Mem = $mem }
}

function Format-SiloResourcesLine {
	<#
	.SYNOPSIS
		The '[silo-resources]' cohort-log line: per-replica limits, whole-window
		peaks and the per-minute series ('<minute>/<value>', comma separated).
	#>
	[CmdletBinding()] param(
		[hashtable] $Metrics,
		[double] $CpuLimitCores = 0,
		[double] $MemLimitBytes = 0,
		[string] $Unavailable
	)
	if ($Unavailable) { return "[silo-resources] unavailable=$Unavailable" }
	$inv = [System.Globalization.CultureInfo]::InvariantCulture
	$cpuSeries = @($Metrics.Cpu.GetEnumerator() | ForEach-Object { '{0}/{1}' -f $_.Key, $_.Value.ToString('0.###', $inv) }) -join ','
	$memSeries = @($Metrics.Mem.GetEnumerator() | ForEach-Object { '{0}/{1}' -f $_.Key, ([long]$_.Value).ToString($inv) }) -join ','
	$peakCpu = if ($Metrics.Cpu.Count -gt 0) { (@($Metrics.Cpu.Values) | Measure-Object -Maximum).Maximum.ToString('0.###', $inv) } else { 'n/a' }
	$peakMem = if ($Metrics.Mem.Count -gt 0) { ([long](@($Metrics.Mem.Values) | Measure-Object -Maximum).Maximum).ToString($inv) } else { 'n/a' }
	return ('[silo-resources] cpuLimitCores={0} memLimitBytes={1} peakCpuCores={2} peakMemBytes={3} cpuMinutes={4} memMinutes={5}' -f
		$CpuLimitCores.ToString('0.###', $inv), ([long]$MemLimitBytes).ToString($inv), $peakCpu, $peakMem, $cpuSeries, $memSeries)
}

function Read-SiloResourcesLine {
	<#
	.SYNOPSIS
		Parse the last '[silo-resources]' line of a cohort log.
	.OUTPUTS
		$null when the log has no such line or it reads 'unavailable';
		otherwise a hashtable: CpuLimitCores, MemLimitBytes (0 when unknown),
		Cpu and Mem (sorted minute -> value dictionaries).
	#>
	[CmdletBinding()] param([AllowEmptyString()][string] $Text)
	if ([string]::IsNullOrEmpty($Text)) { return $null }
	$all = [regex]::Matches($Text, '\[silo-resources\][^\r\n]*')
	if ($all.Count -eq 0) { return $null }
	$line = $all[$all.Count - 1].Value
	if ($line -match 'unavailable=') { return $null }
	$inv = [System.Globalization.CultureInfo]::InvariantCulture
	$field = { param($n) $m = [regex]::Match($line, "(?:^|\s)$n=(\S*)"); if ($m.Success) { $m.Groups[1].Value } else { '' } }
	$series = {
		param($raw)
		$d = [System.Collections.Generic.SortedDictionary[string, double]]::new([System.StringComparer]::Ordinal)
		foreach ($pair in ($raw -split ',')) {
			$i = $pair.LastIndexOf('/')
			if ($i -le 0) { continue }
			$v = 0.0
			if (-not [double]::TryParse($pair.Substring($i + 1), [System.Globalization.NumberStyles]::Float, $inv, [ref]$v)) { continue }
			$d[$pair.Substring(0, $i)] = $v
		}
		return , $d
	}
	$cpuLimit = 0.0; [void][double]::TryParse((& $field 'cpuLimitCores'), [System.Globalization.NumberStyles]::Float, $inv, [ref]$cpuLimit)
	$memLimit = 0.0; [void][double]::TryParse((& $field 'memLimitBytes'), [System.Globalization.NumberStyles]::Float, $inv, [ref]$memLimit)
	return @{
		CpuLimitCores = $cpuLimit
		MemLimitBytes = $memLimit
		Cpu = (& $series (& $field 'cpuMinutes'))
		Mem = (& $series (& $field 'memMinutes'))
	}
}

function Get-SiloResourcePeak {
	<#
	.SYNOPSIS
		The largest value of a per-minute series whose minute overlaps
		[SinceUtc, UntilUtc]. Without a window, the whole series. $null when no
		minute qualifies.
	#>
	[CmdletBinding()] param(
		[AllowNull()] $Series,
		[Nullable[datetime]] $SinceUtc,
		[Nullable[datetime]] $UntilUtc
	)
	if ($null -eq $Series -or $Series.Count -eq 0) { return $null }
	$inv = [System.Globalization.CultureInfo]::InvariantCulture
	$lo = if ($null -ne $SinceUtc) { ([datetime]$SinceUtc).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm', $inv) } else { $null }
	$hi = if ($null -ne $UntilUtc) { ([datetime]$UntilUtc).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm', $inv) } else { $null }
	$peak = $null
	foreach ($kv in $Series.GetEnumerator()) {
		if ($null -ne $lo -and [string]::CompareOrdinal($kv.Key, $lo) -lt 0) { continue }
		if ($null -ne $hi -and [string]::CompareOrdinal($kv.Key, $hi) -gt 0) { continue }
		if ($null -eq $peak -or $kv.Value -gt $peak) { $peak = [double]$kv.Value }
	}
	return $peak
}
