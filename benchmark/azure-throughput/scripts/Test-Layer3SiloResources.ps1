#!/usr/bin/env pwsh
#requires -Version 7.0
<#
.SYNOPSIS
	Offline regressions for the Layer 3 silo resource telemetry: Azure Monitor
	CPU and memory response reduction, the '[silo-resources]' line round trip,
	window slicing, malformed input, and the harvest's never-throw contract.
	Needs no Azure.

.EXAMPLE
	pwsh -File benchmark/azure-throughput/scripts/Test-Layer3SiloResources.ps1
#>
[CmdletBinding()] param()
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$passed = 0
function Assert-Case([string] $Name, [bool] $Condition) {
	if (-not $Condition) { throw "FAIL: $Name" }
	$script:passed++
	Write-Host "PASS: $Name"
}

. (Join-Path $PSScriptRoot '_silo-resources.ps1')

# --- Response reduction ------------------------------------------------------
$json = @{
	value = @(
		@{
			name = @{ value = 'UsageNanoCores' }
			timeseries = @(
				@{ data = @(@{ timeStamp = '2026-12-02T10:00:00Z'; maximum = 1.5e9 }, @{ timeStamp = '2026-12-02T10:01:00Z'; maximum = 2.0e9 }, @{ timeStamp = '2026-12-02T10:02:00Z' }) },
				@{ data = @(@{ timeStamp = '2026-12-02T10:00:00Z'; maximum = 3.25e9 }, @{ timeStamp = '2026-12-02T10:01:00Z'; maximum = $null }, @{ timeStamp = 'not-a-time'; maximum = 9e9 }) }
			)
		},
		@{
			name = @{ value = 'WorkingSetBytes' }
			timeseries = @(
				@{ data = @(@{ timeStamp = '2026-12-02T10:00:00Z'; maximum = 1073741824.0 }) },
				@{ data = @(@{ timeStamp = '2026-12-02T10:00:00Z'; maximum = 2147483648.0 }, @{ timeStamp = '2026-12-02T10:01:00Z'; maximum = 1610612736.0 }) }
			)
		},
		@{ name = @{ value = 'Replicas' }; timeseries = @(@{ data = @(@{ timeStamp = '2026-12-02T10:00:00Z'; maximum = 4.0 }) }) }
	)
} | ConvertTo-Json -Depth 10
$m = ConvertFrom-SiloResourceMetricsResponse -Json $json
Assert-Case 'cpu keeps the busiest pod per minute' ($m.Cpu['2026-12-02T10:00'] -eq 3.25)
Assert-Case 'cpu skips null and absent maxima' ($m.Cpu['2026-12-02T10:01'] -eq 2.0 -and -not $m.Cpu.ContainsKey('2026-12-02T10:02'))
Assert-Case 'malformed timestamp is skipped, not fatal' ($m.Cpu.Count -eq 2)
Assert-Case 'memory keeps the busiest pod per minute' ($m.Mem['2026-12-02T10:00'] -eq 2147483648.0 -and $m.Mem['2026-12-02T10:01'] -eq 1610612736.0)
Assert-Case 'unrelated metric ignored' ($m.Cpu.Count -eq 2 -and $m.Mem.Count -eq 2)

$empty = ConvertFrom-SiloResourceMetricsResponse -Json ''
Assert-Case 'empty response yields empty series' ($empty.Cpu.Count -eq 0 -and $empty.Mem.Count -eq 0)
$noValue = ConvertFrom-SiloResourceMetricsResponse -Json '{"value":[]}'
Assert-Case 'no metrics yields empty series' ($noValue.Cpu.Count -eq 0)

# --- Line round trip ---------------------------------------------------------
$line = Format-SiloResourcesLine -Metrics $m -CpuLimitCores 4 -MemLimitBytes 8GB
Assert-Case 'line carries the peaks' ($line -match 'peakCpuCores=3\.25 ' -and $line -match 'peakMemBytes=2147483648 ')
$r = Read-SiloResourcesLine -Text "noise`n$line`nmore noise"
Assert-Case 'round trip limits' ($r.CpuLimitCores -eq 4 -and $r.MemLimitBytes -eq 8GB)
Assert-Case 'round trip series' ($r.Cpu.Count -eq 2 -and $r.Cpu['2026-12-02T10:00'] -eq 3.25 -and $r.Mem['2026-12-02T10:01'] -eq 1610612736)

$partial = @{ Cpu = $m.Cpu; Mem = $empty.Mem }
$pl = Format-SiloResourcesLine -Metrics $partial
Assert-Case 'partial series renders n/a peak' ($pl -match 'peakMemBytes=n/a ' -and $pl -match 'cpuLimitCores=0 ')
$pr = Read-SiloResourcesLine -Text $pl
Assert-Case 'partial series round trip' ($pr.Cpu.Count -eq 2 -and $pr.Mem.Count -eq 0 -and $pr.MemLimitBytes -eq 0)

Assert-Case 'unavailable line reads as null' ($null -eq (Read-SiloResourcesLine -Text (Format-SiloResourcesLine -Unavailable 'query-failed')))
Assert-Case 'missing line reads as null' ($null -eq (Read-SiloResourcesLine -Text "[storage-metrics] account=x`n"))
Assert-Case 'empty text reads as null' ($null -eq (Read-SiloResourcesLine -Text ''))
$last = Read-SiloResourcesLine -Text ("[silo-resources] unavailable=query-failed`n" + $line)
Assert-Case 'last line wins' ($null -ne $last -and $last.Cpu.Count -eq 2)

$bad = Read-SiloResourcesLine -Text '[silo-resources] cpuLimitCores=abc memLimitBytes= peakCpuCores=n/a peakMemBytes=n/a cpuMinutes=2026-12-02T10:00/x,garbage,2026-12-02T10:01/1.5 memMinutes='
Assert-Case 'malformed values are skipped, not fatal' ($bad.CpuLimitCores -eq 0 -and $bad.Cpu.Count -eq 1 -and $bad.Cpu['2026-12-02T10:01'] -eq 1.5 -and $bad.Mem.Count -eq 0)

# --- Window slicing ----------------------------------------------------------
$s = $r.Cpu
Assert-Case 'whole-series peak' ((Get-SiloResourcePeak $s) -eq 3.25)
$utc = { param($t) [datetime]::SpecifyKind([datetime]::Parse($t, [System.Globalization.CultureInfo]::InvariantCulture), [DateTimeKind]::Utc) }
Assert-Case 'window excludes earlier minute' ((Get-SiloResourcePeak $s -SinceUtc (& $utc '2026-12-02T10:01:30')) -eq 2.0)
Assert-Case 'window bounds are inclusive minutes' ((Get-SiloResourcePeak $s -SinceUtc (& $utc '2026-12-02T10:00:59') -UntilUtc (& $utc '2026-12-02T10:00:01')) -eq 3.25)
Assert-Case 'empty window is null' ($null -eq (Get-SiloResourcePeak $s -SinceUtc (& $utc '2026-12-02T11:00:00')))
Assert-Case 'null series is null' ($null -eq (Get-SiloResourcePeak $null))

# --- Harvest never throws ----------------------------------------------------
$common = [System.Management.Automation.Language.Parser]::ParseFile((Join-Path $PSScriptRoot 'aca-common.ps1'), [ref]$null, [ref]$null)
$fn = $common.Find({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -eq 'Get-AcaSiloResourceMetricsLine' }, $true)
. ([scriptblock]::Create($fn.Extent.Text))
$ctx = @{ resourceGroup = 'rg'; siloApp = 'app'; siloCpu = 4.0; siloMemoryGi = 8.0 }
$since = & $utc '2026-12-02T10:00:10'; $until = & $utc '2026-12-02T10:00:50'
function Write-Warning { }

function Invoke-Az { param([Parameter(ValueFromRemainingArguments)] $a) throw 'boom' }
Assert-Case 'query failure reads unavailable' ((Get-AcaSiloResourceMetricsLine -Context $ctx -RevisionName r -SinceUtc $since -UntilUtc $until -MaxWaitSec 0) -eq '[silo-resources] unavailable=query-failed')

function Invoke-Az { param([Parameter(ValueFromRemainingArguments)] $a) if ($a -contains 'account') { 'sub' } else { '{', '"value": []', '}' } }
Assert-Case 'empty series reads unavailable' ((Get-AcaSiloResourceMetricsLine -Context $ctx -RevisionName r -SinceUtc $since -UntilUtc $until -MaxWaitSec 0) -eq '[silo-resources] unavailable=no-points-reported')

function Invoke-Az { param([Parameter(ValueFromRemainingArguments)] $a) if ($a -contains 'account') { 'sub' } else { 'not json' } }
Assert-Case 'invalid json reads unavailable' ((Get-AcaSiloResourceMetricsLine -Context $ctx -RevisionName r -SinceUtc $since -UntilUtc $until -MaxWaitSec 0) -eq '[silo-resources] unavailable=query-failed')

$multiLine = $json -split "`n"
function Invoke-Az { param([Parameter(ValueFromRemainingArguments)] $a) if ($a -contains 'account') { 'sub' } else { $multiLine } }
$ok = Get-AcaSiloResourceMetricsLine -Context $ctx -RevisionName r -SinceUtc $since -UntilUtc $until -MaxWaitSec 0
Assert-Case 'multi-line az output is joined and parsed' ($ok -match 'cpuLimitCores=4 memLimitBytes=8589934592 peakCpuCores=3\.25 ')
$noLimits = Get-AcaSiloResourceMetricsLine -Context @{ resourceGroup = 'rg'; siloApp = 'app' } -RevisionName r -SinceUtc $since -UntilUtc $until -MaxWaitSec 0
Assert-Case 'context without limits reads 0' ($noLimits -match 'cpuLimitCores=0 memLimitBytes=0 ')

Write-Host "All $passed silo-resource cases passed." -ForegroundColor Green
