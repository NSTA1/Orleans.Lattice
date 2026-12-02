#!/usr/bin/env pwsh
#requires -Version 7.0
<#
.SYNOPSIS
    Local regression tests for benchmark/tree-size-report.ps1: log parsing,
    knee detection and block rendering. Loads only function definitions,
    never the report's Azure-running Main.
#>
[CmdletBinding()] param()
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$path = Join-Path $PSScriptRoot '..\..\tree-size-report.ps1'
$tokens = $null
$errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile(
    (Resolve-Path $path), [ref]$tokens, [ref]$errors)
if ($errors.Count -gt 0) { throw ($errors -join "`n") }
foreach ($function in $ast.FindAll({
    param($node)
    $node -is [System.Management.Automation.Language.FunctionDefinitionAst]
}, $false)) {
    . ([scriptblock]::Create($function.Extent.Text))
}

. (Join-Path $PSScriptRoot '_silo-resources.ps1')

$passed = 0
function Assert-Case([string] $Name, [bool] $Condition) {
    if (-not $Condition) { throw "FAIL: $Name" }
    $script:passed++
}

# A stray "``" continuation passes a literal backtick as the next parameter's value.
$cohortCall = @($ast.FindAll({
    param($node)
    $node -is [System.Management.Automation.Language.CommandAst] -and
        $node.CommandElements[0].Extent.Text -eq '$runCohort'
}, $true))
Assert-Case 'driver invokes run-cohort-aca once' ($cohortCall.Count -eq 1)
Assert-Case 'run-cohort-aca call has no literal backtick argument' (-not @($cohortCall[0].CommandElements |
    Where-Object { $_.Extent.Text -match '^`+$' }))
Assert-Case 'run-cohort-aca call passes -ExtraSiloEnv' (@($cohortCall[0].CommandElements |
    Where-Object { $_.Extent.Text -eq '-ExtraSiloEnv' }).Count -eq 1)

$tmp = Join-Path ([IO.Path]::GetTempPath()) "tree-size-selftest-$PID"
New-Item -ItemType Directory -Path $tmp -Force | Out-Null
try {
    # --- Ladder log splitting and segment parsing -----------------------------
    $log = Join-Path $tmp 'ladder.log'
    @(
        '[producer] warm-up complete'
        '[producer] tree-size-rung index=0 rung=1000000 phase=seed from=0'
        '[producer] preseed-progress treeId=t keys=524288'
        '[producer] preseed treeId=ts-1 entries=1000000 payloadBytes=245 method=bulk-append chunkSize=16384 attempts=62 elapsedMs=40000 segmentStart=0 segmentEntries=1000000'
        '[producer] tree-size-rung index=0 rung=1000000 phase=measure'
        '[producer] read-latency t=12.0s count=100 p50Ms=9.0 p95Ms=40.0 p99Ms=80.0 maxMs=120.0'
        '[producer] read-latency-final window=total unit=key count=300000 p50Ms=1.200 p95Ms=9.500 p99Ms=30.000 maxMs=120.000'
        '[producer] read-latency-final window=steady unit=key count=225000 p50Ms=1.100 p95Ms=2.000 p99Ms=4.000 p999Ms=8.000 maxMs=60.000'
        '[silo] FINAL ops=300,000 failed=0 discarded=0 elapsed=61.0s unresolved=0 unresolvedFlushes=0'
        '[producer] DONE total=300000'
        '[producer] tree-size-rung index=0 rung=1000000 phase=end'
        '[producer] tree-size-rung index=1 rung=3000000 phase=seed from=1000000'
        '[producer] preseed treeId=ts-1 entries=3000000 payloadBytes=245 method=bulk-append chunkSize=16384 attempts=123 elapsedMs=80000 segmentStart=1000000 segmentEntries=2000000'
        '[producer] tree-size-rung index=1 rung=3000000 phase=measure'
        '[producer] read-latency-final window=steady unit=key count=1,000 p50Ms=1.000 p95Ms=9.000 p99Ms=18.000 maxMs=20.000'
        '[silo] FINAL ops=1,234,567 failed=1,002 discarded=0 elapsed=61.0s unresolved=3 unresolvedFlushes=1'
        '[producer] DONE total=1234567'
        '[producer] tree-size-rung index=1 rung=3000000 phase=end'
        '[producer] tree-size-rung index=2 rung=10000000 phase=seed from=3000000'
        '[producer] preseed-progress treeId=t keys=4194304'
        'Verdict     : WEDGE'
    ) | Set-Content $log
    $l = Read-TreeSizeLadderLog -Path $log
    Assert-Case 'cohort verdict parsed' ($l.verdict -eq 'WEDGE')
    Assert-Case 'ladder incomplete' (-not $l.ladderComplete)
    Assert-Case 'one segment per rung' (@($l.rungs.Keys) -join ',' -eq '1m,3m,10m')
    $r1 = $l.rungs['1m']; $r3 = $l.rungs['3m']; $r10 = $l.rungs['10m']
    Assert-Case 'rung 1 seed segment' ($r1.seedSegmentStart -eq 0 -and $r1.seedSegmentEntries -eq 1000000 -and $r1.seedElapsedMs -eq 40000)
    Assert-Case 'rung 1 steady window chosen' ($r1.p95Ms -eq 2.0 -and $r1.readCount -eq 225000)
    Assert-Case 'p999 parsed' ($r1.p999Ms -eq 8.0 -and $r1.p99Ms -eq 4.0 -and $r1.maxMs -eq 60.0)
    Assert-Case 'rung 1 usable' ((Test-TreeSizeMeasureUsable $r1) -and (Test-TreeSizeSeedUsable $r1))
    Assert-Case 'rung 2 seed segment' ($r3.seedSegmentStart -eq 1000000 -and $r3.seedSegmentEntries -eq 2000000)
    Assert-Case 'rung 2 does not see rung 1 latency' ($r3.p95Ms -eq 9.0)
    Assert-Case 'grouped FINAL failed parsed' ($r3.failed -eq 1002)
    Assert-Case 'grouped FINAL unresolved parsed' ($r3.unresolved -eq 3)
    Assert-Case 'unresolved rung unusable' (-not (Test-TreeSizeMeasureUsable $r3))
    Assert-Case 'truncated rung has no end' (-not $r10.hasEnd -and $null -eq $r10.p95Ms)
    Assert-Case 'truncated rung unusable' (-not (Test-TreeSizeMeasureUsable $r10) -and -not (Test-TreeSizeSeedUsable $r10))
    Assert-Case 'usable rung count' ((Get-TreeSizeUsableRungCount -Cohort $l -Ladder @(1000000, 3000000, 10000000)) -eq 1)

    $missing = Read-TreeSizeLadderLog -Path (Join-Path $tmp 'absent.log')
    Assert-Case 'missing log yields no rungs' ($missing.rungs.Count -eq 0 -and $null -eq $missing.verdict)

    # Log Analytics reorders lines within one second: the closing lines of a
    # rung can follow its phase=end marker (seen on the first live cohort).
    $shuffled = Join-Path $tmp 'shuffled.log'
    @(
        '[producer] tree-size-rung index=0 rung=1000000 phase=seed from=0'
        '[producer] preseed treeId=ts-1 entries=1000000 payloadBytes=245 method=bulk-append chunkSize=16384 attempts=62 elapsedMs=537254 segmentStart=0 segmentEntries=1000000'
        '[producer] tree-size-rung index=0 rung=1000000 phase=measure'
        '[producer] read-latency-final window=total unit=key count=298000 p50Ms=1.797 p95Ms=6.048 p99Ms=17.108 maxMs=142.934'
        '[silo] FINAL ops=298,000 failed=0 discarded=0 elapsed=60.3s unresolved=0 unresolvedFlushes=0'
        '[producer] tree-size-rung index=0 rung=1000000 phase=end'
        '[producer] tree-size-ladder complete rungs=1 seeded=1000000'
        '[producer] read-latency-final window=steady unit=key count=225102 p50Ms=1.721 p95Ms=5.311 p99Ms=11.584 maxMs=142.934'
        '[producer] DONE total=298,000 elapsed=60.162s avg=4,953 msg/s'
        'Verdict     : HEALTHY'
    ) | Set-Content $shuffled
    $s = Read-TreeSizeLadderLog -Path $shuffled
    $s1 = $s.rungs['1m']
    Assert-Case 'legacy line without p999 parses' ($null -eq $s1.p999Ms -and $s1.maxMs -eq 142.934)
    Assert-Case 'reordered steady line still attributed' ($s1.p95Ms -eq 5.311 -and $s1.readCount -eq 225102 -and $s1.done)
    Assert-Case 'reordered rung usable' ((Test-TreeSizeMeasureUsable $s1) -and (Test-TreeSizeSeedUsable $s1) -and $s1.seedElapsedMs -eq 537254)
    Assert-Case 'no utc stamps yields n/a peaks' ($null -eq $s1.peakCpuCores -and $null -eq $s1.peakMemBytes -and (Format-TreeSizeCpu $s1) -eq 'n/a')

    # --- Peak silo CPU / memory per rung window -------------------------------
    $rlog = Join-Path $tmp 'resources.log'
    @(
        '[producer] tree-size-rung index=0 rung=100000 phase=seed from=0 utc=2026-11-22T01:00:10.0000000Z'
        '[producer] preseed treeId=ts-1 entries=100000 payloadBytes=245 method=bulk-append chunkSize=16384 attempts=7 elapsedMs=9000 segmentStart=0 segmentEntries=100000'
        '[producer] tree-size-rung index=0 rung=100000 phase=measure utc=2026-11-22T01:01:00.0000000Z'
        '[producer] read-latency-final window=steady unit=key count=1,000 p50Ms=1.000 p95Ms=2.000 p99Ms=3.000 p999Ms=3.500 maxMs=4.000'
        '[producer] tree-size-rung index=0 rung=100000 phase=end utc=2026-11-22T01:02:05.0000000Z'
        '[producer] tree-size-rung index=1 rung=300000 phase=seed from=100000 utc=2026-11-22T01:02:06.0000000Z'
        '[producer] preseed treeId=ts-1 entries=300000 payloadBytes=245 method=bulk-append chunkSize=16384 attempts=7 elapsedMs=9000 segmentStart=100000 segmentEntries=200000'
        '[producer] tree-size-rung index=1 rung=300000 phase=measure utc=2026-11-22T01:03:00.0000000Z'
        '[producer] read-latency-final window=steady unit=key count=1,000 p50Ms=1.000 p95Ms=2.000 p99Ms=3.000 p999Ms=3.500 maxMs=4.000'
        '[producer] tree-size-rung index=1 rung=300000 phase=end utc=2026-11-22T01:04:30.0000000Z'
        '[silo-resources] cpuLimitCores=4 memLimitBytes=8589934592 peakCpuCores=3.9 peakMemBytes=6442450944 cpuMinutes=2026-11-22T00:59/3.9,2026-11-22T01:00/1.0,2026-11-22T01:01/2.0,2026-11-22T01:02/1.5,2026-11-22T01:03/3.0,2026-11-22T01:05/3.9 memMinutes=2026-11-22T00:59/6442450944,2026-11-22T01:00/1073741824,2026-11-22T01:01/2147483648,2026-11-22T01:02/2684354560,2026-11-22T01:03/4294967296,2026-11-22T01:05/6442450944'
    ) | Set-Content $rlog
    $rl = Read-TreeSizeLadderLog -Path $rlog
    $ra = $rl.rungs['100k']; $rb = $rl.rungs['300k']
    Assert-Case 'rung peak cpu within window' ($ra.peakCpuCores -eq 2.0 -and $rb.peakCpuCores -eq 3.0)
    Assert-Case 'rung peak mem within window' ($ra.peakMemBytes -eq 2684354560 -and $rb.peakMemBytes -eq 4294967296)
    Assert-Case 'rung limits carried' ($ra.cpuLimitCores -eq 4 -and $ra.memLimitBytes -eq 8589934592)
    Assert-Case 'cpu formatted' ((Format-TreeSizeCpu $rb) -eq '3.00 cores (75%)')
    Assert-Case 'mem formatted' ((Format-TreeSizeMem $rb) -eq '4.00 GiB (50%)')
    $ulog = Join-Path $tmp 'unavailable.log'
    @(Get-Content $rlog | Where-Object { $_ -notlike '`[silo-resources`]*' }) + '[silo-resources] unavailable=metrics-query-failed' | Set-Content $ulog
    $ua = (Read-TreeSizeLadderLog -Path $ulog).rungs['100k']
    Assert-Case 'unavailable resources yields n/a' ($null -eq $ua.peakCpuCores -and (Format-TreeSizeMem $ua) -eq 'n/a' -and $ua.p95Ms -eq 2.0)
    $nlog = Join-Path $tmp 'nores.log'
    @(Get-Content $rlog | Where-Object { $_ -notlike '`[silo-resources`]*' }) | Set-Content $nlog
    Assert-Case 'absent resources line yields n/a' ($null -eq (Read-TreeSizeLadderLog -Path $nlog).rungs['300k'].peakCpuCores)

    # --- Formatting ---------------------------------------------------------
    Assert-Case 'size format M' ((Format-TreeSize 30000000) -eq '30 M')
    Assert-Case 'size tag' ((Format-SizeTag 1000000) -eq '1m')
    Assert-Case 'duration minutes' ((Format-Duration 125000) -eq '2 min 05 s')
    Assert-Case 'duration seconds' ((Format-Duration 9000) -eq '9 s')
    Assert-Case 'duration hours' ((Format-Duration 18000000) -eq '5 h 00 min')
    Assert-Case 'rate' ((Format-Rate 2000000 100000) -eq '20,000')

    # --- Knee and rendering -------------------------------------------------
    function New-Rung([long] $Start, [long] $Entries, [long] $Ms, [double] $P95) {
        [ordered]@{ hasEnd = $true; seedMethod = 'bulk-append'; seedSegmentStart = $Start; seedSegmentEntries = $Entries; seedElapsedMs = $Ms
            p50Ms = 1.0; p95Ms = $P95; p99Ms = $P95 * 2; p999Ms = $P95 * 3; readCount = 1000; failed = 0; unresolved = 0 }
    }
    $pa = New-Rung 0 1 1 1.0; $pa['peakCpuCores'] = 1.0; $pa['cpuLimitCores'] = 4.0
    $pb = New-Rung 0 1 1 1.0; $pb['peakCpuCores'] = 3.0; $pb['peakMemBytes'] = 2GB
    $pc = New-Rung 0 1 1 1.0; $pc['peakCpuCores'] = 2.0; $pc['peakMemBytes'] = 4GB
    $pm = Merge-TreeSizeRepeats -Samples @($pa, $pb, $pc)
    Assert-Case 'merge medians peaks' ($pm.peakCpuCores -eq 2.0 -and $pm.peakMemBytes -eq 3GB -and $pm.cpuLimitCores -eq 4.0)
    $state = [ordered]@{
        region = 'westus3'; dotnetVersion = '10.0'; gitSha = 'abc1234'; measuredDate = '2026-11-22'
        workloadMode = 'get-point'; vehiclesPerSilo = 1000; tickHz = 5; durationSec = 60; degradeP95Ms = 5.0
        sizes = @(1000000, 3000000, 10000000); siloAxisSizes = @(1000000, 10000000); siloCounts = @(1, 2, 4)
        cohorts = [ordered]@{
            'ladder-n1' = [ordered]@{ verdict = 'HEALTHY'; rungs = [ordered]@{
                    '1m' = New-Rung 0 1000000 40000 2.0; '3m' = New-Rung 1000000 2000000 80000 2.8; '10m' = New-Rung 3000000 7000000 300000 9.0 } }
            'ladder-n2' = [ordered]@{ verdict = 'HEALTHY'; rungs = [ordered]@{
                    '1m' = New-Rung 0 1000000 25000 1.5; '10m' = New-Rung 1000000 9000000 200000 2.5 } }
            'ladder-n4' = [ordered]@{ verdict = 'WEDGE'; rungs = [ordered]@{
                    '1m' = New-Rung 0 1000000 20000 1.2 } }
        }
    }
    $knee = Get-TreeSizeKnee -State $state
    Assert-Case 'knee within' ($knee.Within -eq 3000000)
    Assert-Case 'knee exceeded' ($knee.Exceeded -eq 10000000)
    Assert-Case 'silo ladder uses axis sizes' ((Get-TreeSizeLadderFor -State $state -Silos 2) -join ',' -eq '1000000,10000000')

    $ladder = Render-TreeSizeLadder -State $state
    Assert-Case 'ladder cohortN' ($ladder.CohortN -eq 3)
    Assert-Case 'ladder summary' ($ladder.Block -match 'stayed within 1.5x of its 1 M-key baseline \(2.00 ms\) up to 3 M keys and degraded at 10 M')
    Assert-Case 'ladder row' ($ladder.Block -match '\| 10 M \| 7 M \| 5 min 00 s \| 23,333 \| 1.00 ms \| 9.00 ms \| 18.0 ms \| 27.0 ms \| 1,000 \| n/a \| n/a \| yes \|')
    Assert-Case 'ladder CRLF header' ($ladder.Block.StartsWith("<!-- perf-table:treesize:start`r`n  schema=v1`r`n"))

    $silos = Render-TreeSizeSilos -State $state
    Assert-Case 'silo cohortN' ($silos.CohortN -eq 5)
    Assert-Case 'silo row' ($silos.Block -match '\| 1 M \| 2.00 ms \(1.00 ms\) \| 1.50 ms \(1.00 ms\) \| 1.20 ms \(1.00 ms\) \|')
    Assert-Case 'silo unmeasured cell' ($silos.Block -match '\| 10 M \| 9.00 ms \(1.00 ms\) \| 2.50 ms \(1.00 ms\) \| _not measured_ \|')

    Assert-Case 'cumulative seed n1 to 10M' ((Get-TreeSizeCumulativeSeedMs -State $state -Silos 1 -Size 10000000) -eq 420000)
    Assert-Case 'cumulative seed gap is null' ($null -eq (Get-TreeSizeCumulativeSeedMs -State $state -Silos 4 -Size 10000000))
    $seed = Render-TreeSizeSeed -State $state
    Assert-Case 'seed cohortN' ($seed.CohortN -eq 5)
    Assert-Case 'seed row n1' ($seed.Block -match '\| 1 \| 40 s \(25,000\) \| 7 min 00 s \(23,810\) \|')
    Assert-Case 'seed row n4' ($seed.Block -match '\| 4 \| 20 s \(50,000\) \| _not measured_ \|')
    Assert-Case 'seed meta drops load keys' ($seed.Block -notmatch 'vehiclesPerSilo=')

    $s4 = [ordered]@{}; foreach ($k in $state.Keys) { $s4[$k] = $state[$k] }
    $s4['ladderSilos'] = 4; $s4['siloCounts'] = @(4)
    $s4['cohorts'] = [ordered]@{ 'ladder-n4' = [ordered]@{ verdict = 'HEALTHY'; rungs = [ordered]@{
                '1m' = New-Rung 0 1000000 40000 2.0; '3m' = New-Rung 1000000 2000000 80000 2.8; '10m' = New-Rung 3000000 7000000 300000 9.0 } } }
    Assert-Case 'ladderSilos=4 uses full sizes' ((Get-TreeSizeLadderFor -State $s4 -Silos 4) -join ',' -eq '1000000,3000000,10000000')
    $k4 = Get-TreeSizeKnee -State $s4
    Assert-Case 'ladderSilos=4 knee' ($k4.Within -eq 3000000 -and $k4.Exceeded -eq 10000000)
    $l4 = Render-TreeSizeLadder -State $s4
    Assert-Case 'ladderSilos=4 summary' ($l4.Block -match "4 silos' read P95 stayed within 1.5x")
    Assert-Case 'ladderSilos=4 meta' ($l4.Block -match 'ladderSilos=4')
    Assert-Case 'ladderSilos=1 summary' ($ladder.Block -match "One silo's read P95 stayed within")
    $null = Render-TreeSizeSilos -State $s4
    $null = Render-TreeSizeSeed -State $s4

    # --- Read verifier: parsing and INCONSISTENT ----------------------------
    $vlog = Join-Path $tmp 'verify.log'
    @(
        '[producer] tree-size-rung index=0 rung=100000 phase=seed from=0'
        '[producer] preseed treeId=ts-1 entries=100000 payloadBytes=245 method=bulk-append chunkSize=16384 attempts=7 elapsedMs=9000 segmentStart=0 segmentEntries=100000'
        '[producer] tree-size-rung index=0 rung=100000 phase=measure'
        '[producer] read-latency-final window=steady unit=key count=1,000 p50Ms=1.000 p95Ms=2.000 p99Ms=3.000 maxMs=4.000'
        '[producer] read-verify-final verified=1,000 mismatch=2 missing=0 unverifiable=5 sample=1'
        '[producer] tree-size-rung index=0 rung=100000 phase=end'
    ) | Set-Content $vlog
    $v1 = (Read-TreeSizeLadderLog -Path $vlog).rungs['100k']
    Assert-Case 'verify fields parsed' ($v1.verifyVerified -eq 1000 -and $v1.verifyMismatch -eq 2 -and $v1.verifyMissing -eq 0 -and $v1.verifyUnverifiable -eq 5)
    Assert-Case 'mismatch is inconsistent' (-not (Test-TreeSizeRungConsistent $v1))
    Assert-Case 'no verify line is consistent' (Test-TreeSizeRungConsistent $r1)
    $missingRung = New-Rung 0 100000 9000 2.0; $missingRung['verifyMismatch'] = 0; $missingRung['verifyMissing'] = 1
    Assert-Case 'missing key is inconsistent' (-not (Test-TreeSizeRungConsistent $missingRung))
    Assert-Case 'inconsistent verdict' ((Get-TreeSizeVerdict -Rung $v1 -Baseline $null) -eq 'INCONSISTENT')
    Assert-Case 'inconsistent repeat wins merge' ((Merge-TreeSizeRepeats -Samples @((New-Rung 0 1 1 1.0), $missingRung, (New-Rung 0 1 1 1.0))) -eq $missingRung)

    $bad = [ordered]@{}; foreach ($k in $state.Keys) { $bad[$k] = $state[$k] }
    $bad['cohorts'] = [ordered]@{ 'ladder-n1' = [ordered]@{ verdict = 'HEALTHY'; rungs = [ordered]@{
                '1m' = New-Rung 0 1000000 40000 2.0; '3m' = $missingRung; '10m' = New-Rung 3000000 7000000 300000 9.0 } } }
    $badKnee = Get-TreeSizeKnee -State $bad
    Assert-Case 'knee skips inconsistent rung' ($badKnee.Within -eq 1000000 -and $badKnee.Exceeded -eq 10000000)
    Assert-Case 'inconsistent rung not usable' ((Get-TreeSizeUsableRungCount -Cohort $bad.cohorts['ladder-n1'] -Ladder @(1000000, 3000000, 10000000)) -eq 2)
    Assert-Case 'inconsistent row rendered' ((Render-TreeSizeLadder -State $bad).Block -match '\| 3 M \|[^\r\n]*\| INCONSISTENT \|')
    Assert-Case 'cohort inconsistent detected' (Test-TreeSizeCohortInconsistent $bad.cohorts['ladder-n1'])
    Assert-Case 'clean cohort not inconsistent' (-not (Test-TreeSizeCohortInconsistent $state.cohorts['ladder-n1']) -and -not (Test-TreeSizeCohortInconsistent $null))

    # --- Repeats: median, range and the spread gate -------------------------
    Assert-Case 'median odd' ((Get-TreeSizeMedian @(3, 1, 2)) -eq 2)
    Assert-Case 'median even' ((Get-TreeSizeMedian @(4, 1, 2, 3)) -eq 2.5)
    Assert-Case 'repeat 1 key unchanged' ((Get-TreeSizeCohortKey -Silos 2) -eq 'ladder-n2' -and (Get-TreeSizeCohortKey -Silos 2 -Repeat 3) -eq 'ladder-n2-r3')
    $rep = [ordered]@{}; foreach ($k in $state.Keys) { $rep[$k] = $state[$k] }
    $rep['repeats'] = 3; $rep['spreadGatePct'] = 25
    $rep['cohorts'] = [ordered]@{
        'ladder-n1' = [ordered]@{ verdict = 'HEALTHY'; rungs = [ordered]@{ '1m' = New-Rung 0 1000000 40000 2.0; '3m' = New-Rung 1000000 2000000 80000 4.0 } }
        'ladder-n1-r2' = [ordered]@{ verdict = 'HEALTHY'; rungs = [ordered]@{ '1m' = New-Rung 0 1000000 50000 2.2; '3m' = New-Rung 1000000 2000000 90000 8.0 } }
        'ladder-n1-r3' = [ordered]@{ verdict = 'HEALTHY'; rungs = [ordered]@{ '1m' = New-Rung 0 1000000 60000 2.1; '3m' = New-Rung 1000000 2000000 70000 4.2 } }
    }
    $m1 = Get-TreeSizeRung -State $rep -Silos 1 -Size 1000000
    Assert-Case 'repeat median p95' ($m1.p95Ms -eq 2.1 -and $m1.repeats -eq 3 -and $m1.seedElapsedMs -eq 50000)
    Assert-Case 'repeat range' ($m1.p95MinMs -eq 2.0 -and $m1.p95MaxMs -eq 2.2 -and -not $m1.spreadWide)
    $m3 = Get-TreeSizeRung -State $rep -Silos 1 -Size 3000000
    Assert-Case 'wide spread flagged' ($m3.spreadWide -and $m3.p95Ms -eq 4.2)
    Assert-Case 'wide degraded verdict' ((Get-TreeSizeVerdict -Rung $m3 -Baseline $m1 -KneeFactor 1.5) -eq 'yes (wide)')
    $repBlock = (Render-TreeSizeLadder -State $rep).Block
    Assert-Case 'range rendered' ($repBlock -match '2\.10 ms \[2\.00 ms - 2\.20 ms, n=3\]')
    Assert-Case 'wide rendered' ($repBlock -match '\| 3 M \|[^\r\n]*\| yes \(wide\) \|')
    Assert-Case 'baseline rendered' ($repBlock -match '\| 1 M \|[^\r\n]*\| baseline \|')
    Assert-Case 'single repeat unaffected' ((Get-TreeSizeRung -State $state -Silos 1 -Size 1000000).p95Ms -eq 2.0)
    $wobble = @((New-Rung 0 1 1 2.895), (New-Rung 0 1 1 3.596), (New-Rung 0 1 1 4.095))
    Assert-Case 'spread under floor not wide' (-not (Merge-TreeSizeRepeats -Samples $wobble -SpreadGatePct 30 -SpreadFloorMs 1.5).spreadWide)
    Assert-Case 'spread without floor wide' ((Merge-TreeSizeRepeats -Samples $wobble -SpreadGatePct 30 -SpreadFloorMs 0).spreadWide)

    # --- Noise-band knee: baseline, factor and band overlap -----------------
    $rel = [ordered]@{}; foreach ($k in $state.Keys) { $rel[$k] = $state[$k] }
    $rel['cohorts'] = [ordered]@{ 'ladder-n1' = [ordered]@{ verdict = 'HEALTHY'; rungs = [ordered]@{
                '1m' = New-Rung 0 1000000 40000 3.0; '3m' = New-Rung 1000000 2000000 80000 5.5; '10m' = New-Rung 3000000 7000000 300000 7.0 } } }
    Assert-Case 'baseline is smallest usable rung' ((Get-TreeSizeBaseline -State $rel -Silos 1).Size -eq 1000000)
    Assert-Case 'default knee factor' ((Get-TreeSizeKneeFactor -State $rel) -eq 1.5)
    $relKnee = Get-TreeSizeKnee -State $rel
    Assert-Case 'knee at 1.5x' ($relKnee.Within -eq 1000000 -and $relKnee.Exceeded -eq 3000000 -and $relKnee.Baseline -eq 1000000)
    $rel['kneeFactor'] = 2.0
    $relKnee = Get-TreeSizeKnee -State $rel
    Assert-Case 'knee factor override' ($relKnee.Within -eq 3000000 -and $relKnee.Exceeded -eq 10000000)
    $relBlock = (Render-TreeSizeLadder -State $rel).Block
    Assert-Case 'knee meta published' ($relBlock -match 'kneeFactor=2' -and $relBlock -match 'baselineP95Ms=3' -and $relBlock -match 'baseline=1m')
    $baseBand = New-Rung 0 1 1 3.0; $baseBand['p95MinMs'] = 2.0; $baseBand['p95MaxMs'] = 4.0
    $overlap = New-Rung 0 1 1 5.0; $overlap['p95MinMs'] = 3.5; $overlap['p95MaxMs'] = 8.0
    Assert-Case 'overlapping band not degraded' (-not (Test-TreeSizeDegraded -Rung $overlap -Baseline $baseBand -KneeFactor 1.5))
    $overlap['p95MinMs'] = 4.5
    Assert-Case 'separated band degraded' (Test-TreeSizeDegraded -Rung $overlap -Baseline $baseBand -KneeFactor 1.5)
    $rel.Remove('kneeFactor')
    $allNo = [ordered]@{}; foreach ($k in $state.Keys) { $allNo[$k] = $state[$k] }
    $allNo['cohorts'] = [ordered]@{ 'ladder-n1' = [ordered]@{ verdict = 'HEALTHY'; rungs = [ordered]@{
                '1m' = New-Rung 0 1000000 40000 3.0; '3m' = New-Rung 1000000 2000000 80000 3.5; '10m' = New-Rung 3000000 7000000 300000 4.0 } } }
    Assert-Case 'knee beyond ladder' ((Render-TreeSizeLadder -State $allNo).Block -match 'at every size measured, up to 10 M keys; the knee lies beyond the ladder')
    # --- Document update is idempotent and keeps notes single ----------------
    $doc = "intro`r`n`r`n<!-- perf-table:treesize:start -->`r`n<!-- perf-table:treesize:end -->`r`n`r`nmid`r`n`r`n<!-- perf-table:treesize-silos:start -->`r`n<!-- perf-table:treesize-silos:end -->`r`n`r`n<!-- perf-table:treesize-seed:start -->`r`n<!-- perf-table:treesize-seed:end -->`r`n`r`ntail`r`n"
    $once = Update-TreeSizeDoc -Content $doc -State $state
    $twice = Update-TreeSizeDoc -Content $once -State $state
    Assert-Case 'doc update idempotent' ($once -eq $twice)
    Assert-Case 'one note per block' (([regex]::Matches($twice, '> Measured ')).Count -eq 3)
    Assert-Case 'surrounding prose kept' ($twice.Contains("mid`r`n") -and $twice.EndsWith("tail`r`n"))
    Assert-Case 'doc is ASCII' (-not ($twice -match '[^\x00-\x7F]'))

    # --- State round trip through JSON (the -Resume / -DryRun path) ----------
    $round = $state | ConvertTo-Json -Depth 10 | ConvertFrom-Json -AsHashtable
    Assert-Case 'state round trip renders identically' ((Update-TreeSizeDoc -Content $doc -State $round) -eq $once)
} finally {
    Remove-Item $tmp -Recurse -Force -ErrorAction SilentlyContinue
}

Write-Host "Test-TreeSizeReport: $passed checks passed" -ForegroundColor Green
