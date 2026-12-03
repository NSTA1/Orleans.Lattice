#!/usr/bin/env pwsh
#requires -Version 7.0
<#
.SYNOPSIS
    Local regression tests for the sliced Layer 3 silo-log harvest: the slice
    planner, the merge order, the fast-path prefix query, and the parallel
    fetch path (against a stubbed az on PATH, no Azure).
.DESCRIPTION
    The silo-log harvest used to page one globally ordered query, re-running
    and re-sorting the whole window per 5,000-row page, which made a
    550,000-line harvest quadratic (about 1.5 hours). It now plans
    per-replica time slices from per-minute counts, fetches them in
    parallel and merges them locally. These cases pin the parts whose
    failure would silently lose, duplicate or reorder lines.
#>
[CmdletBinding()] param()
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

. (Join-Path $PSScriptRoot 'aca-common.ps1')

$failures = 0
function Assert-Case([string] $Name, [bool] $Condition) {
    if ($Condition) { Write-Host "PASS $Name" -ForegroundColor Green }
    else { Write-Host "FAIL $Name" -ForegroundColor Red; $script:failures++ }
}

$since = [datetime]::SpecifyKind([datetime]'2026-10-13T12:00:17', [DateTimeKind]::Utc)
$until = [datetime]::SpecifyKind([datetime]'2026-10-13T12:09:41', [DateTimeKind]::Utc)
function Count([string] $Replica, [int] $Minute, [long] $Rows, [long] $Bytes = 100) {
    @{ ContainerGroupName_s = $Replica; m = ([datetime]'2026-10-13T12:00:00Z').ToUniversalTime().AddMinutes($Minute).ToString('o'); n = $Rows; bytes = $Bytes }
}

# --- Planner -------------------------------------------------------------
$plan = @(Get-AcaSiloLogSlicePlan -Counts @(
    (Count 'rep-b' 0 40), (Count 'rep-b' 1 40), (Count 'rep-b' 2 40), (Count 'rep-b' 5 10),
    (Count 'rep-a' 3 5), (Count 'rep-a' 4 0)
) -SinceUtc $since -UntilUtc $until -MaxRows 100)
Assert-Case 'replicas are planned in ordinal order' (($plan | ForEach-Object Replica) -join ',' -eq 'rep-a,rep-b,rep-b')
Assert-Case 'an empty minute does not create a slice' (@($plan | Where-Object Replica -eq 'rep-a').Count -eq 1 -and $plan[0].Rows -eq 5)
Assert-Case 'a single-slice replica covers the whole window inclusively' ($plan[0].StartUtc -eq $since -and $plan[0].EndUtc -eq $until -and $plan[0].EndInclusive)
Assert-Case 'slices split once the row bound would be passed' ($plan[1].Rows -eq 80 -and $plan[2].Rows -eq 50)
Assert-Case 'the first slice starts at the window start' ($plan[1].StartUtc -eq $since -and -not $plan[1].EndInclusive)
Assert-Case 'an inner boundary falls on the next slice''s first minute' ($plan[1].EndUtc -eq $plan[2].StartUtc -and $plan[2].StartUtc -eq ([datetime]'2026-10-13T12:02:00Z').ToUniversalTime())
Assert-Case 'the last slice ends at the window end inclusively' ($plan[2].EndUtc -eq $until -and $plan[2].EndInclusive)

$plan = @(Get-AcaSiloLogSlicePlan -Counts @((Count 'r' 0 1 600), (Count 'r' 1 1 600), (Count 'r' 2 1 600)) -SinceUtc $since -UntilUtc $until -MaxRows 100 -MaxBytes 1000)
Assert-Case 'slices split on the byte bound too' ($plan.Count -eq 3)
$plan = @(Get-AcaSiloLogSlicePlan -Counts @((Count 'r' 0 500)) -SinceUtc $since -UntilUtc $until -MaxRows 100)
Assert-Case 'one minute over the bound is a slice of its own (paged on fetch)' ($plan.Count -eq 1 -and $plan[0].Rows -eq 500)
Assert-Case 'no counts plan no slices' (@(Get-AcaSiloLogSlicePlan -Counts @() -SinceUtc $since -UntilUtc $until).Count -eq 0)

# --- Merge ---------------------------------------------------------------
$rows = @(
    @{ TimeGenerated = '2026-10-13T12:00:02Z'; ContainerGroupName_s = 'rep-a'; Log_s = 'z' },
    @{ TimeGenerated = '2026-10-13T12:00:01Z'; ContainerGroupName_s = 'rep-b'; Log_s = 'b' },
    @{ TimeGenerated = '2026-10-13T12:00:01Z'; ContainerGroupName_s = 'rep-a'; Log_s = 'y' },
    @{ TimeGenerated = '2026-10-13T12:00:01Z'; ContainerGroupName_s = 'rep-a'; Log_s = 'x' },
    @{ TimeGenerated = [datetime]::SpecifyKind([datetime]'2026-10-13T12:00:00.5', [DateTimeKind]::Utc); ContainerGroupName_s = 'rep-c'; Log_s = 'first' }
)
$merged = @(Merge-AcaSiloLogRows -Rows $rows)
Assert-Case 'merge orders by time, then replica, then line (ordinal)' (($merged | ForEach-Object { $_.Log_s }) -join ',' -eq 'first,x,y,b,z')
Assert-Case 'merge mixes DateTime and ISO timestamps' ($merged[0].Log_s -eq 'first')
$reversed = @(Merge-AcaSiloLogRows -Rows ([object[]]($rows[($rows.Count - 1)..0])))
Assert-Case 'merge is independent of slice arrival order' ((($reversed | ForEach-Object { $_.Log_s }) -join ',') -eq (($merged | ForEach-Object { $_.Log_s }) -join ','))
Assert-Case 'merging nothing yields nothing' (@(Merge-AcaSiloLogRows -Rows @()).Count -eq 0)

# --- Fetch paths against a stubbed az ----------------------------------------
# The parallel path runs Invoke-Az in fresh runspaces, which resolve 'az' from
# PATH, so the stub is a script on PATH rather than a function. It logs one file
# per query: parallel appends to one file race and drop lines.
$stubDir = Join-Path ([IO.Path]::GetTempPath()) "aca-slice-stub-$PID"
$null = New-Item -ItemType Directory -Force -Path $stubDir
Set-Content -Path (Join-Path $stubDir 'az.ps1') -Encoding utf8 -Value @"
`$kql = `$args[[array]::IndexOf(`$args, '--analytics-query') + 1]
Set-Content -Path (Join-Path '$stubDir' ([guid]::NewGuid().ToString('N') + '.q')) -Value `$kql
if (`$kql.Contains('by ContainerGroupName_s, e |')) { '[]'; exit 0 }
if (`$kql.Contains('bytes = sum(strlen(Log_s))')) {
    @(foreach (`$r in 'rep-a','rep-b','rep-c') { foreach (`$m in 0..3) { @{ ContainerGroupName_s = `$r; m = ([datetime]'2026-10-13T12:00:00Z').ToUniversalTime().AddMinutes(`$m).ToString('o'); n = 100; bytes = 1000 } } }) | ConvertTo-Json -AsArray
    exit 0
}
`$r = [regex]::Match(`$kql, "ContainerGroupName_s == '([^']+)'").Groups[1].Value
`$from = [datetime]::Parse([regex]::Match(`$kql, 'TimeGenerated >= datetime\(([^)]+)\)').Groups[1].Value, [cultureinfo]::InvariantCulture, 'AdjustToUniversal,AssumeUniversal')
`$to = [datetime]::Parse([regex]::Match(`$kql, 'TimeGenerated <=? datetime\(([^)]+)\)').Groups[1].Value, [cultureinfo]::InvariantCulture, 'AdjustToUniversal,AssumeUniversal')
@(foreach (`$m in 0..3) { `$t = ([datetime]'2026-10-13T12:00:00Z').ToUniversalTime().AddMinutes(`$m).AddSeconds(30); if (`$t -ge `$from -and `$t -lt `$to) { @{ TimeGenerated = `$t.ToString('o'); ContainerGroupName_s = `$r; Log_s = "line `$r `$m" } } }) | ConvertTo-Json -AsArray
exit 0
"@
$savedPath = $env:PATH
$env:PATH = $stubDir + [IO.Path]::PathSeparator + $env:PATH
try {
    $ctx = @{ siloApp = 'silo'; workspaceId = 'workspace' }
    $w0 = ([datetime]'2026-10-13T12:00:00Z').ToUniversalTime(); $w1 = $w0.AddMinutes(5)
    $lines = @(Get-AcaSiloLog $ctx $w0 $w1 -RevisionName 'rev' -IncludeDiagnostics -SliceMaxRows 200 -ThrottleLimit 4 3>$null)
    $queries = @(Get-ChildItem $stubDir -Filter *.q | ForEach-Object { Get-Content -Raw $_.FullName } | ForEach-Object { $_.Trim() })
    $sliceCount = @($queries | Where-Object { -not $_.Contains('bytes = sum(strlen(Log_s))') -and -not $_.Contains('by ContainerGroupName_s, e |') }).Count
    Assert-Case 'parallel fetch plans two slices per replica' ($sliceCount -eq 6)
    Assert-Case 'parallel fetch returns every row exactly once' ($lines.Count -eq 12 -and @($lines | Sort-Object -Unique).Count -eq 12)
    $order = @($lines | ForEach-Object { [regex]::Match($_, 'line (rep-\w) (\d)').Groups | Select-Object -Skip 1 | ForEach-Object Value } )
    $expected = @(foreach ($m in 0..3) { foreach ($r in 'rep-a', 'rep-b', 'rep-c') { $r; "$m" } })
    Assert-Case 'parallel fetch merges in time, then replica order' (($order -join ',') -eq ($expected -join ','))
    Assert-Case 'every query is single-line' (@($queries | Where-Object { $_ -match "`n" }).Count -eq 0)

    Remove-Item (Join-Path $stubDir '*.q')
    $null = @(Get-AcaSiloLog $ctx $w0 $w1 -RevisionName 'rev' -IncludeDiagnostics -OnlyPrefixes "[await-diag] state=census", "it's" -ThrottleLimit 1 3>$null)
    $queries = @(Get-ChildItem $stubDir -Filter *.q | ForEach-Object { Get-Content -Raw $_.FullName } | ForEach-Object { $_.Trim() })
    Assert-Case 'the fast path skips the suppressed-event count' (@($queries | Where-Object { $_.Contains('by ContainerGroupName_s, e |') }).Count -eq 0)
    Assert-Case 'the fast path filters on the requested prefixes, escaped' (@($queries | Where-Object { -not ($_.Contains("Log_s startswith '[await-diag] state=census'") -and $_.Contains("Log_s startswith 'it\'s'")) }).Count -eq 0)
} finally {
    $env:PATH = $savedPath
    Remove-Item -Recurse -Force $stubDir -ErrorAction SilentlyContinue
}

if ($failures -gt 0) { throw "$failures case(s) failed" }
Write-Host 'All slice-harvest cases passed.' -ForegroundColor Green
