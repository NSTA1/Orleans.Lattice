<#
.SYNOPSIS
	Replaces the silos of a running cluster one at a time with other builds, and checks
	that nothing an operation was acknowledged for is lost.

.DESCRIPTION
	Starts -SiloCount silos of the first image tag and the oracle, which runs a workload
	and remembers what every acknowledged operation did. Then works through the rest of
	-Sequence. Each step names a tag, and optionally how many silos should run it:

	  v10.6.0, cand           every silo to cand
	  v10.6.0, cand:2, v10.6.0   two silos to cand, then back

	Each silo is stopped gracefully, or killed with -Kill, and its replacement starts on
	the same storage. After the last step the oracle stops the workload and makes its
	checks; the script throws unless they all pass. See README.md, "Rolling upgrade".

	Results are in benchmark/.run/msl/<run>/: oracle.log, one log per silo, steps.csv.

.EXAMPLE
	./build-upgrade-images.ps1 -Oracle
	./build-upgrade-images.ps1 -Tag v10.6.0 -LatticeRef lattice-v10.6.0
	./build-upgrade-images.ps1 -Tag cand
	./run-rolling-upgrade.ps1 -Sequence v10.6.0, cand -ExpectVersion @{ 'v10.6.0' = '10.6.0' }
#>
[CmdletBinding()]
param(
	[Parameter(Mandatory)] [ValidateCount(1, 10)] [ValidatePattern('^[a-z0-9][a-z0-9_.]*(:\d)?$')] [string[]] $Sequence,
	[ValidateRange(3, 8)] [int] $SiloCount = 3,
	# Kill the silos instead of stopping them.
	[switch] $Kill,
	# Kill them only from this replacement step on; 1 is the first after the start. 0 leaves it to -Kill.
	[ValidateRange(0, 9)] [int] $KillFromStep = 0,
	# Fail on every wrong answer, including those v10.6.0 is known to give. Only for a sequence
	# whose every build has the fixes of #6951, #6966 and #6975.
	[switch] $StrictReads,
	# Fails the run when a silo of a tag reports another library version.
	[hashtable] $ExpectVersion = @{},
	# Seconds of workload before the first replacement, after each one, and after each step.
	[int] $WarmUpSec = 60,
	[int] $SoakSec = 90,
	[int] $HoldSec = 60,
	# Seconds from the first replacement during which leaves divide and the WAL is trimmed on the
	# original tree while two versions serve it. The adaptive split and the resize are requested
	# after them, just before the next silo is stopped.
	[int] $StructuralDelaySec = 90,
	# Seconds to wait after them until the oracle has seen a WAL trimmed while two versions are up.
	[int] $TrimWaitSec = 600,
	# Refills of the second tree, whose log they make long, to wait for as well before the next silo is stopped.
	[int] $MinRefills = 0,
	# And records per log partition of the first tree.
	[int] $MinLog = 0,
	# Seconds in which every key is to be read after a replacement; the time it took is reported.
	[ValidateRange(60, 3600)] [int] $ReadPatienceSec = 240,
	# How many groups of keys are asked for at once after a restart of every silo. A shard answers its calls one after another.
	[ValidateRange(1, 64)] [int] $OpenParallel = 64,
	# Seconds in which keys that are wrong at the end are read again, to tell a lost one from a late one.
	[ValidateRange(30, 3600)] [int] $SettleSec = 720,
	# Seconds after the load to wait for a split, resize or reshard before the checks begin.
	[ValidateRange(0, 3600)] [int] $StructuralWaitSec = 600,
	# Writes per second until one soak after the first replacement, so that it can be compared with
	# another run's; then the full load. 0 is the full load from the start.
	[ValidateRange(0, 1000)] [int] $FirstPace = 0,
	# Keep that pace until a WAL was trimmed while two versions are up, or -TrimWaitSec is over.
	[switch] $PaceUntilTrimmed,
	[int] $Writers = 4,
	# Writers that send batches of new keys and nothing else.
	[int] $BatchWriters = 2,
	# Writers that range-delete and refill keys of the second tree, whose shards are merged and split meanwhile.
	[int] $RefillWriters = 2,
	[int] $SagaWriters = 2,
	# Writers whose writes meet a range delete: counters, keys written during one, atomic batches around one.
	# v10.6.0 has faults there that no build it is replaced with can undo (#7006, #7021, #7022).
	[int] $RacingWriters = 1,
	# Hold those writers back until the last silo runs the last build of the sequence. They then use
	# keys that no earlier build ever wrote.
	[switch] $RacesAfterUpgrade,
	# After the last step, resize the first tree again and kill the silo that runs the resize while it
	# switches from the old copy to the new one. A miss is tried again, with a resize back.
	[switch] $KillDuringSwitch,
	# Before the first step, kill every silo once while a leaf is in its second division and its stored
	# snapshot is older than the first.
	[switch] $KillDuringDivision,
	# After the first replacement, kill a silo right after a leaf was born on it by a division from the other
	# version: so many times per version while first snapshots are refused, and as often while they are not (#7080).
	[ValidateRange(0, 5)] [int] $DivisionKills = 0,
	# After the first replacement, append in bulk to eight small trees whose shard root and last leaf are on silos
	# of either version, with values that take the last leaf over its byte limit and with small ones (#7090).
	[switch] $BulkAppends,
	# Only the tree whose leaves divide: no other load, no shard moves, no checks but its own. -DivisionKills then
	# applies after every replacement that leaves two versions up.
	[switch] $DivideOnly,
	# How long a silo is waited for that no leaf brings to a second division. The load goes on meanwhile.
	[ValidateRange(1, 60)] [int] $DivisionWaitMin = 10,
	# Request the adaptive split, the resize and the reshards only after the last replacement, and keep
	# the library's own shard splits and merges off until then. A v10.6.0 silo floods any other silo
	# with a write that meets a shard being closed (#7018).
	[switch] $StructuralAfterUpgrade,
	# No adaptive split, resize or reshard at all, and the library's own shard splits and merges stay off. For a
	# sequence that ends on v10.6.0, whose silos can flood each other while a shard moves (#7018).
	[switch] $NoStructural,
	# After the first replacement and trim, split one shard of the first tree, wait until that is over, and only
	# then go on. With -PaceUntilTrimmed the writes are still slow meanwhile, so that few meet the closed shard.
	[switch] $SplitWhileMixed,
	# Leave the library's options at their defaults, except how often the WAL is trimmed: once an hour
	# would be never in a run. The resizes then keep the default of 128 children, too.
	[switch] $ProductDefaults,
	# A smaller value loads the single-threaded WAL Azurite less; leaves divide at the same key count.
	[ValidateRange(64, 32768)] [int] $ValueBytes = 2048,
	[ValidateRange(0, 200)] [int] $StorageLatencyMs = 2,
	# Azurites for the WAL. One uses a single core; the eight WAL partitions of every tree are
	# spread over them.
	[ValidateRange(1, 8)] [int] $WalAccounts = 4,
	[double] $SiloCpus = 2,
	[string] $SiloMemory = '3g',
	[int] $ReadyTimeoutSec = 180,
	# Extra NAME=value variables for every silo, for example LATTICE_BENCH_AWAIT_DIAG_MS=5.
	[string[]] $ExtraSiloEnv = @(),
	# Keep every write to the grain state and the WAL with its body, in writes/<silo>/. The oracle then no
	# longer reads the WAL, so wal.tsv and wal-second.tsv stay empty.
	[switch] $RecordWrites,
	[int] $ChecksTimeoutSec = 3600,
	[string] $RunTag = '',
	# How long the log has, after the final rebuild, to trim past where it then ended.
	[ValidateRange(60, 3600)] [int] $FloorBudgetSec = 600,
	# Graceful restarts of every silo, a quiet minute apart, before the rebuild; and before
	# the first, a copy of the storage that is checked last. 0 leaves out all of it.
	[ValidateRange(0, 5)] [int] $Restarts = 2,
	[switch] $KeepContainers,
	[string] $OutRoot = (Join-Path $PSScriptRoot '..\.run\msl')
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$run = "upg$((Get-Date).ToUniversalTime().ToString('MMddHHmmss'))" + $(if ($RunTag) { "-$RunTag" } else { '' })
$label = "lattice.msl.run=$run"
$network = "$run-net"
$outDir = Join-Path $OutRoot $run
New-Item -ItemType Directory -Force $outDir | Out-Null
# Start-Process does not take a \\?\ path for a redirection.
$logDir = (Resolve-Path $outDir).ProviderPath -replace '^\\\\\?\\', ''

$accountKey = 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='
function Get-AzuriteConn([string] $hostName) {
	"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=$accountKey;TableEndpoint=http://${hostName}:10002/devstoreaccount1;"
}

function Invoke-Docker {
	$output = & docker @args 2>&1
	if ($LASTEXITCODE -ne 0) { throw "docker $($args[0]) $($args[1]) failed: $output" }
	$output
}

function Write-Step([string] $what) {
	"$((Get-Date).ToUniversalTime().ToString('o')),$what" | Add-Content (Join-Path $outDir 'steps.csv')
	Write-Host "[upgrade] $what"
}

function Assert-Running {
	if ((docker inspect -f '{{.State.Running}}' "$run-oracle") -ne 'true') { throw "The oracle stopped early; see $outDir." }
	Assert-Silos
}

# Every silo the run counts as up must be, so call this only where none is being replaced.
function Assert-Silos {
	foreach ($silo in @($silos.Values)) {
		$running, $code, $ended = "$(docker inspect -f '{{.State.Running}} {{.State.ExitCode}} {{.State.FinishedAt}}' $silo.Container)" -split ' '
		if ($running -eq 'true') { continue }
		$why = [string](@(docker logs $silo.Container 2>&1) -match 'Out of memory|OutOfMemoryException|Fatal error|Unhandled exception' | Select-Object -First 1)
		$what = "$($silo.Name) died by itself at $ended with exit code $code$(if ($why) { ": $($why.Substring(0, [math]::Min(160, $why.Length)))" })"
		Write-Step "FAILED: $what"
		throw $what
	}
}

function Wait-Running([int] $seconds) {
	$until = (Get-Date).AddSeconds($seconds)
	do {
		Assert-Running
		$left = ($until - (Get-Date)).TotalSeconds
		if ($left -gt 0) { Start-Sleep -Milliseconds ([int](1000 * [math]::Min(5, $left))) }
	} while ((Get-Date) -lt $until)
}

$shared = @("UPGRADE_CLUSTER_ID=$run", "UPGRADE_STATE_CONN=$(Get-AzuriteConn "$run-azurite-state")")
$silos = @{}
$storageRoles = @('state', 'wal') + @(if ($WalAccounts -gt 1) { 1..($WalAccounts - 1) | ForEach-Object { "wal$_" } })
$generation = 0
$followers = @()
$memory = $null

function Start-Silo([int] $slot, [string] $tag, [bool] $autoStructure = $true) {
	if ($NoStructural) { $autoStructure = $false }
	$script:generation++
	# The oracle reads the version of a silo from its name, up to '-s'.
	$name = "$tag-s$slot-g$script:generation"
	$envArgs = @($shared + "UPGRADE_WAL_CONN=$(Get-AzuriteConn "$run-azurite-wal")" + "UPGRADE_WAL_EXTRA_CONNS=$(@($storageRoles | Where-Object { $_ -match '^wal\d$' } | ForEach-Object { Get-AzuriteConn "$run-azurite-$_" }) -join '|')" + "UPGRADE_SILO_NAME=$name" + "UPGRADE_RECORD_WRITES=$(if ($RecordWrites) { '/tmp/writes' })" + "UPGRADE_HOLD_DIVISION=$([int][bool]$KillDuringDivision)" + "UPGRADE_REFUSE_FIRST_SNAPSHOTS=$([int]($DivisionKills -gt 0))" + "UPGRADE_PRODUCT_DEFAULTS=$([int][bool]$ProductDefaults)" + "UPGRADE_AUTO_STRUCTURE=$([int]$autoStructure)" + $ExtraSiloEnv | ForEach-Object { '-e'; $_ })
	Invoke-Docker run -d --name "$run-$name" --network $network --label $label --cpus $SiloCpus --memory $SiloMemory @envArgs "lattice-upgrade-silo:$tag" | Out-Null
	# Followed from the start: Docker rotates a busy silo's log away within minutes.
	$script:followers += Start-Process docker -ArgumentList 'logs', '-f', '-t', "$run-$name" -WindowStyle Hidden -PassThru `
		-RedirectStandardOutput (Join-Path $logDir "$name.log") -RedirectStandardError (Join-Path $logDir "$name.err.log")
	$script:silos[$slot] = [pscustomobject]@{ Tag = $tag; Name = $name; Container = "$run-$name" }
	$deadline = (Get-Date).AddSeconds($ReadyTimeoutSec)
	while (-not ((docker logs "$run-$name" 2>&1) -match '^\[silo\] ready')) {
		if ((docker inspect -f '{{.State.Running}}' "$run-$name") -ne 'true') { throw "$name exited before it was ready; see its log." }
		if ((Get-Date) -gt $deadline) { throw "$name was not ready within ${ReadyTimeoutSec}s." }
		Start-Sleep -Seconds 1
	}
	$banner = [string]((docker logs "$run-$name" 2>&1) -match '^\[silo\] name=' | Select-Object -First 1)
	$version = [regex]::Match($banner, 'library=(\S+)').Groups[1].Value
	if ($ExpectVersion.ContainsKey($tag) -and $version -ne $ExpectVersion[$tag]) { throw "$name reports library $version, not $($ExpectVersion[$tag])." }
	Write-Step "started $name $($banner -replace '^\[silo\] name=\S+ ', '')"
}

function Stop-Silo([int] $slot, [bool] $hard) {
	$silo = $silos[$slot]
	if ($hard) { Invoke-Docker kill $silo.Container | Out-Null } else { Invoke-Docker stop -t 60 $silo.Container | Out-Null }
	Write-Step "$(if ($hard) { 'killed' } else { 'stopped' }) $($silo.Name)"
}

function Wait-Azurite([string] $name) {
	$deadline = (Get-Date).AddSeconds(60)
	do {
		if ((Get-Date) -gt $deadline) { throw "$name is not listening." }
		Start-Sleep -Milliseconds 500
		docker exec $name nc -z 127.0.0.1 10002 *> $null
	} while ($LASTEXITCODE -ne 0)
}

# Copies the storage to Azurites of its own, <run>-<as>-state, -wal, -wal1 and so on. No silo may be
# running, or writing. The copies stay in memory: Azurite on disk rewrites its whole database
# every few seconds, which alone saturates this cluster.
function Save-Storage([string] $as) {
	foreach ($role in $storageRoles) {
		$copy = "$run-$as-$role"
		Invoke-Docker run -d --name $copy --network $network --label $label mcr.microsoft.com/azure-storage/azurite:latest `
			azurite-table --tableHost 0.0.0.0 --inMemoryPersistence --skipApiVersionCheck --loose --silent | Out-Null
		Wait-Azurite $copy
		$copied = Invoke-Docker run --rm --network $network --label $label -e "UPGRADE_COPY_FROM=$(Get-AzuriteConn "$run-azurite-$role")" -e "UPGRADE_COPY_TO=$(Get-AzuriteConn $copy)" lattice-upgrade-oracle:local
		Write-Step "copied $role to $copy`: $((@($copied) -replace '^\[oracle\] copied ', '') -join ', ')"
	}
}

# The slot to replace next: the one that hosts the range-delete fence when it can be, so
# that the fence moves while ranges are open.
function Select-Slot([string] $tag) {
	$candidates = @($silos.Keys | Where-Object { $silos[$_].Tag -ne $tag } | Sort-Object)
	$fence = [regex]::Match("$(@(docker logs --tail 200 "$run-oracle" 2>&1) -match '^\[oracle\] fence silo=' | Select-Object -Last 1)", 'silo=(\S+)').Groups[1].Value
	$host_ = @($candidates | Where-Object { $silos[$_].Name -eq $fence })
	if ($host_.Count -gt 0) { $host_[0] } else { $candidates[0] }
}

function Invoke-KillDuringDivision {
	$waiting = [Collections.Generic.List[int]]::new([int[]](1..$SiloCount))
	$deadline = (Get-Date).AddMinutes($DivisionWaitMin)
	foreach ($slot in $waiting) { Invoke-Docker exec $silos[$slot].Container touch /tmp/hold-division | Out-Null }
	while ($waiting.Count -gt 0 -and (Get-Date) -lt $deadline) {
		Assert-Running
		foreach ($slot in @($waiting)) {
			$silo = $silos[$slot]
			$held = [string](@(docker logs $silo.Container 2>&1) -match '^\[silo\] holds the end of a second division' | Select-Object -First 1)
			if (-not $held) { continue }
			Invoke-Docker kill $silo.Container | Out-Null
			Write-Step "killed $($silo.Name) in a second division: $($held -replace '^\[silo\] holds the end of a second division: ', '')"
			Start-Silo $slot $silo.Tag (-not $StructuralAfterUpgrade)
			$waiting.Remove($slot) | Out-Null
		}
		Start-Sleep -Milliseconds 500
	}
	foreach ($slot in $waiting) {
		Invoke-Docker exec $silos[$slot].Container rm -f /tmp/hold-division | Out-Null
		Write-Step "NOT TESTED: no leaf on $($silos[$slot].Name) came to a second division with an old snapshot within $DivisionWaitMin minutes"
	}
}

# Waits for a line of the oracle since a moment.
function Wait-Oracle([string] $since, [string] $pattern, [int] $seconds) {
	$until = (Get-Date).AddSeconds($seconds)
	do {
		$line = @(docker logs --since $since "$run-oracle" 2>&1) -match $pattern | Select-Object -First 1
		if ($line) { return "$line" }
		Start-Sleep -Milliseconds 200
	} while ((Get-Date) -lt $until)
}

function Invoke-BulkAppends {
	$since = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
	Invoke-Docker exec "$run-oracle" touch /tmp/bulk-appends | Out-Null
	$done = Wait-Oracle $since '^\[oracle\] bulk appends done' 300
	Write-Step $(if ($done) { $done -replace '^\[oracle\] ', '' } else { 'NOT TESTED: the bulk appends did not end within 300s' })
}

function Invoke-KillAfterDivision {
	foreach ($refuse in $true, $false) {
		foreach ($side in @('newer', 'oldest') * $DivisionKills) {
			Assert-Running
			$how = "first snapshots $(if ($refuse) { 'refused' } else { 'stored as usual' })"
			$armed = @(if ($refuse) { $silos.Values.Container })
			foreach ($container in $armed) { Invoke-Docker exec $container touch /tmp/refuse-first-snapshots | Out-Null }
			$since = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
			Invoke-Docker exec "$run-oracle" sh -c "echo $side > /tmp/kill.new && mv /tmp/kill.new /tmp/kill-after-division" | Out-Null
			$said = Wait-Oracle $since '^\[oracle\] kill-after-division on=' 180
			$slot = $null
			if ($said) {
				$name = [regex]::Match($said, ' on=(\S+)').Groups[1].Value
				$slot = $silos.Keys | Where-Object { $silos[$_].Name -eq $name } | Select-Object -First 1
				if ($null -eq $slot) { throw "The new leaf is on $name, which is not a silo of this run." }
				Invoke-Docker kill $silos[$slot].Container | Out-Null
				Invoke-Docker exec "$run-oracle" touch /tmp/division-killed | Out-Null
				Write-Step "killed $name after a division onto the $side version, $how`: $($said -replace '^\[oracle\] kill-after-division ', '')"
				$opened = Wait-Oracle $since '^\[oracle\] reopened' 300
				Write-Step $(if ($opened) { $opened -replace '^\[oracle\] ', '' } else { 'the new leaf did not open again within 300s' })
			}
			else {
				Invoke-Docker exec "$run-oracle" rm -f /tmp/kill-after-division | Out-Null
				Write-Step "NOT TESTED: no leaf divided onto the $side version within 180s, $how"
			}
			foreach ($container in $armed) { if ($null -eq $slot -or $container -ne $silos[$slot].Container) { Invoke-Docker exec $container rm -f /tmp/refuse-first-snapshots | Out-Null } }
			if ($null -ne $slot) { Start-Silo $slot $silos[$slot].Tag (-not $StructuralAfterUpgrade) }
		}
	}
}

# The calls that got no answer in time between two moments, from the logs of all silos.
function Measure-Unanswered([datetime] $from, [datetime] $to) {
	$all = 0; $batches = 0
	foreach ($file in Get-ChildItem $logDir -Filter '*-s*-g*.log' | Where-Object Name -notmatch '\.err\.log$') {
		$reader = [IO.StreamReader]::new([IO.FileStream]::new($file.FullName, 'Open', 'Read', 'ReadWrite'))
		try {
			while ($null -ne ($line = $reader.ReadLine())) {
				if (-not $line.Contains('did not arrive on time') -or $line.Length -lt 27) { continue }
				$at = [datetime]::MinValue
				if (-not [datetime]::TryParse($line.Substring(0, 27) + 'Z', [cultureinfo]::InvariantCulture, 'AdjustToUniversal', [ref] $at) -or $at -lt $from -or $at -gt $to) { continue }
				$all++
				if ($line -match '->\[\S+ shardroot/upgrade-a\S*\] \S+\.SetManyAsync\(') { $batches++ }
			}
		}
		finally { $reader.Dispose() }
	}
	"$all calls had no answer in time, $batches of them batch writes to shards of the first tree"
}

# What the oracle has said since a moment about the resize it was asked for. A resize from before,
# which the oracle finishes first, is left out.
function Read-Resize([string] $since) {
	$ours = $false
	foreach ($line in @(docker logs --since $since "$run-oracle" 2>&1)) {
		if ($line -match '^\[oracle\] structural resize-to-\d+-started done') { $ours = $true }
		elseif ($ours -and $line -match '^\[oracle\] (resize at=\S+ step=|resize-to-\d+ complete)') { "$line" }
	}
}

function Invoke-KillDuringSwitch {
	$hit = $false
	# 64 is what the resize before left, 128 the size the tree was created with.
	foreach ($leafKeys in 128, 64, 128, 64) {
		if ($hit) { break }
		$since = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ')
		Invoke-Docker exec "$run-oracle" sh -c "echo $leafKeys > /tmp/resize.new && mv /tmp/resize.new /tmp/resize" | Out-Null
		$deadline = (Get-Date).AddMinutes(20)
		$victim = $null
		while ($null -eq $victim) {
			Assert-Running
			if ((Get-Date) -gt $deadline) { throw 'The resize that was to be interrupted did not reach its switch within 20 minutes.' }
			$seen = Read-Resize $since
			$name = [regex]::Match("$($seen | Select-Object -Last 1)", 'step=Swap silo=(\S+)').Groups[1].Value
			if ($name) {
				$victim = $silos.Keys | Where-Object { $silos[$_].Name -eq $name } | Select-Object -First 1
				if ($null -eq $victim) { throw "The resize runs on $name, which is not a silo of this run." }
			}
			elseif ($seen -match 'step=(Reject|Cleanup)|complete at=') { break }
		}
		if ($null -ne $victim) {
			Invoke-Docker kill $silos[$victim].Container | Out-Null
			$killed = (Get-Date).ToUniversalTime()
			Write-Step "killed $($silos[$victim].Name), which ran the switch of the resize to $leafKeys"
			$dead = $silos[$victim].Name
			Start-Silo $victim $silos[$victim].Tag
		}
		while (-not ((Read-Resize $since) -match 'complete at=')) {
			Assert-Running
			if ((Get-Date) -gt $deadline.AddMinutes(10)) { throw "The resize to $leafKeys did not finish within 10 minutes." }
			Start-Sleep -Seconds 1
		}
		if ($null -ne $victim) {
			$ended = (Get-Date).ToUniversalTime()
			# The step is saved, so where the next silo takes it up says whether the switch was cut short.
			$last = -1
			$lines = @(Read-Resize $since)
			for ($i = 0; $i -lt $lines.Count; $i++) { if ($lines[$i] -match "step=\S+ silo=$([regex]::Escape($dead)) ") { $last = $i } }
			$next = "$($lines | Select-Object -Skip ($last + 1) | Where-Object { $_ -match 'step=' -and $_ -notmatch 'silo= ' } | Select-Object -First 1)"
			$hit = $next -match 'step=Swap '
			# A call is given up 30 seconds after it was sent.
			Start-Sleep -Seconds 35
			$counted = Measure-Unanswered $killed $ended.AddSeconds(30)
			Write-Step "$(if ($hit) { 'HIT' } else { 'MISSED' }): the next silo found the resize to $leafKeys at [$($next -replace '^\[oracle\] resize ')], and it ended $([int]($ended - $killed).TotalSeconds)s after the kill; $counted"
		}
		else { Write-Step "MISSED: the switch of the resize to $leafKeys was over before a silo could be killed" }
	}
	if (-not $hit) { Write-Step 'NOT TESTED: no silo was killed during the switch of a resize' }
}

$steps = @($Sequence | ForEach-Object { $tag, $count = $_ -split ':'; [pscustomobject]@{ Tag = $tag; Count = $(if ($count) { [int]$count } else { $SiloCount }) } })
if ($steps[0].Count -ne $SiloCount) { throw 'The first step of -Sequence starts every silo, so it takes no count.' }
foreach ($step in $steps) { if ($step.Count -lt 1 -or $step.Count -gt $SiloCount) { throw "-Sequence asks for $($step.Count) silos of $($step.Tag); the cluster has $SiloCount." } }
$oldest = $steps[0].Tag
# Exact enough for the checks, which only ask for none, one or more.
$replacements = [int](@($steps | Select-Object -Skip 1 | Measure-Object Count -Sum).Sum)
if ($KillFromStep -ge $steps.Count) { throw "-Sequence has only $($steps.Count - 1) steps after the start." }
if ($NoStructural) { $StructuralAfterUpgrade = $true }
if ($DivideOnly) { $Writers = 0; $BatchWriters = 0; $RefillWriters = 0; $SagaWriters = 0; $RacingWriters = 0 }
$rollsBack = @($steps | Select-Object -Skip 1 | Where-Object Tag -eq $oldest).Count -gt 0

[ordered]@{
	run = $run; sequence = $Sequence; siloCount = $SiloCount; kill = [bool]$Kill; strictReads = [bool]$StrictReads
	warmUpSec = $WarmUpSec; soakSec = $SoakSec; holdSec = $HoldSec; structuralDelaySec = $StructuralDelaySec; trimWaitSec = $TrimWaitSec; structuralAfterUpgrade = [bool]$StructuralAfterUpgrade; noStructural = [bool]$NoStructural; paceUntilTrimmed = [bool]$PaceUntilTrimmed; splitWhileMixed = [bool]$SplitWhileMixed; killFromStep = $KillFromStep; divisionKills = $DivisionKills; bulkAppends = [bool]$BulkAppends; divideOnly = [bool]$DivideOnly; openParallel = $OpenParallel; settleSec = $SettleSec; minRefills = $MinRefills; minLog = $MinLog; readPatienceSec = $ReadPatienceSec; firstPace = $FirstPace; writers = $Writers; batchWriters = $BatchWriters; refillWriters = $RefillWriters; sagaWriters = $SagaWriters; valueBytes = $ValueBytes; restarts = $Restarts; storageLatencyMs = $StorageLatencyMs; walAccounts = $WalAccounts
	revisions = [ordered]@{ oracle = (docker image inspect lattice-upgrade-oracle:local --format '{{ index .Config.Labels "lattice.msl.revision" }}') }
	silos = @($steps.Tag | Select-Object -Unique | ForEach-Object { "$_=$(docker image inspect "lattice-upgrade-silo:$_" --format '{{ index .Config.Labels "lattice.msl.revision" }}')" })
} | ConvertTo-Json | Set-Content (Join-Path $outDir 'meta.json')

$exit = $null
try {
	Invoke-Docker network create --label $label $network | Out-Null
	foreach ($role in $storageRoles) {
		$name = "$run-azurite-$role"
		Invoke-Docker run -d --name $name --network $network --label $label mcr.microsoft.com/azure-storage/azurite:latest `
			azurite-table --tableHost 0.0.0.0 --inMemoryPersistence --skipApiVersionCheck --loose --silent | Out-Null
		if ($StorageLatencyMs -gt 0) {
			Invoke-Docker run --rm --network "container:$name" --cap-add NET_ADMIN lattice-msl-netem:local qdisc add dev eth0 root netem delay "${StorageLatencyMs}ms" limit 100000 | Out-Null
		}
	}
	foreach ($role in $storageRoles) { Wait-Azurite "$run-azurite-$role" }
	$memory = Start-ThreadJob -ArgumentList $run, (Join-Path $logDir 'memory.tsv') {
		param($run, $file)
		"utc`tcontainer`tmemory`tcpu`tthreads" | Set-Content $file
		while ($true) {
			$start = [Diagnostics.ProcessStartInfo]::new('docker', "stats --no-stream --format `"{{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}\t{{.PIDs}}`"")
			$start.RedirectStandardOutput = $true; $start.RedirectStandardError = $true; $start.UseShellExecute = $false; $start.CreateNoWindow = $true
			$stats = [Diagnostics.Process]::Start($start)
			$output = $stats.StandardOutput.ReadToEndAsync()
			$at = (Get-Date).ToUniversalTime().ToString('HH:mm:ss')
			# It waits forever for a container that stops meanwhile.
			if ($stats.WaitForExit(8000)) {
				$output.Result -split "`r?`n" | Where-Object { $_ -match "^$run-(.+-s\d+-g\d+|oracle)\t" } | ForEach-Object { "$at`t$($_.Substring($run.Length + 1))" } | Add-Content $file
				Start-Sleep -Seconds 6
			}
			else { $stats.Kill() }
			$stats.Dispose()
		}
	}
	foreach ($slot in 1..$SiloCount) { Start-Silo $slot $oldest (-not $StructuralAfterUpgrade) }

	$envArgs = @($shared + "UPGRADE_OLDEST_TAG=$oldest" + "UPGRADE_ROLLS_BACK=$([int]$rollsBack)" + "UPGRADE_REPLACEMENTS=$replacements" + "UPGRADE_FIRST_PACE=$FirstPace" + "UPGRADE_READ_PATIENCE_SEC=$ReadPatienceSec" + "UPGRADE_OPEN_PARALLEL=$OpenParallel" + "UPGRADE_SETTLE_SEC=$SettleSec" + "UPGRADE_DIVIDE_ONLY=$([int][bool]$DivideOnly)" + "UPGRADE_STRUCTURAL_WAIT_SEC=$StructuralWaitSec" + "UPGRADE_WRITERS=$Writers" + "UPGRADE_BATCH_WRITERS=$BatchWriters" + "UPGRADE_REFILL_WRITERS=$RefillWriters" + "UPGRADE_SAGA_WRITERS=$SagaWriters" + "UPGRADE_RACING_WRITERS=$RacingWriters" + "UPGRADE_RACES_LATER=$([int][bool]$RacesAfterUpgrade)" + "UPGRADE_VALUE_BYTES=$ValueBytes" + "UPGRADE_RESIZE_CHILDREN=$(if ($ProductDefaults) { 128 } else { 64 })" + "UPGRADE_RESTARTS=$Restarts" + "UPGRADE_STRICT_READS=$([int][bool]$StrictReads)" + "UPGRADE_FLOOR_BUDGET_SEC=$FloorBudgetSec" + "UPGRADE_LOG_HEADS_ONLY=$([int][bool]$RecordWrites)" + "UPGRADE_STRUCTURAL_LATER=$([int][bool]$StructuralAfterUpgrade)" | ForEach-Object { '-e'; $_ })
	Invoke-Docker run -d --name "$run-oracle" --network $network --label $label --cpus 2 @envArgs lattice-upgrade-oracle:local | Out-Null
	$deadline = (Get-Date).AddSeconds($ReadyTimeoutSec)
	while (-not ((docker logs "$run-oracle" 2>&1) -match '^\[oracle\] running')) {
		Assert-Running
		if ((Get-Date) -gt $deadline) { throw 'The oracle did not start its workload in time.' }
		Start-Sleep -Seconds 1
	}
	Write-Step "$(@(docker logs $silos[1].Container 2>&1) -match '^\[silo\] settings' | Select-Object -First 1)"
	Write-Step 'workload running'
	if ($KillDuringDivision) { Invoke-KillDuringDivision }
	Wait-Running $WarmUpSec

	$structural = 'waiting'
	function Request-Structural {
		Invoke-Docker exec "$run-oracle" touch /tmp/structural | Out-Null
		Write-Step 'adaptive split and resize requested'
	}
	$stepNumber = 0
	foreach ($step in ($steps | Select-Object -Skip 1)) {
		$stepNumber++
		$hard = $Kill -or ($KillFromStep -gt 0 -and $stepNumber -ge $KillFromStep)
		Write-Step "step $($step.Tag):$($step.Count)"
		while (@($silos.Values | Where-Object Tag -eq $step.Tag).Count -lt $step.Count) {
			Assert-Running
			$slot = Select-Slot $step.Tag
			if ($structural -eq 'due' -and -not $StructuralAfterUpgrade) {
				Request-Structural
				$structural = 'requested'
				# Long enough for the oracle to have started the split, and shorter than the split.
				Start-Sleep -Seconds 2
			}
			$leaving = $silos[$slot].Name
			Invoke-Docker exec "$run-oracle" touch "/tmp/before-stop-$leaving" | Out-Null
			$readUntil = (Get-Date).AddSeconds(45)
			while (-not $DivideOnly -and -not (@(docker logs --tail 60 "$run-oracle" 2>&1) -match "^\[oracle\] batches-before-stop before-stop-$leaving ") -and (Get-Date) -lt $readUntil) { Start-Sleep -Milliseconds 500 }
			$stopping = Get-Date
			Stop-Silo $slot $hard
			$took = [math]::Ceiling(((Get-Date) - $stopping).TotalSeconds)
			Invoke-Docker exec "$run-oracle" sh -c "echo $took > /tmp/stopped && mv /tmp/stopped /tmp/silo-stopped-$($silos[$slot].Name)" | Out-Null
			$isLast = $step -eq $steps[-1] -and @($silos.Values | Where-Object Tag -ne $step.Tag).Count -eq 1
			Start-Silo $slot $step.Tag ($isLast -or -not $StructuralAfterUpgrade)
			Invoke-Docker exec "$run-oracle" touch "/tmp/silo-started-$($silos[$slot].Name)" | Out-Null
			if ($DivideOnly) {
				if (@($silos.Values.Tag | Select-Object -Unique).Count -gt 1) {
					if ($BulkAppends -and $structural -eq 'waiting') { Invoke-BulkAppends; $structural = 'none' }
					Invoke-KillAfterDivision
				}
			}
			elseif ($structural -eq 'waiting') {
				if ($FirstPace -gt 0 -and -not $PaceUntilTrimmed) {
					Wait-Running $SoakSec
					Invoke-Docker exec "$run-oracle" touch /tmp/full-load | Out-Null
					Write-Step 'full load'
				}
				Wait-Running $StructuralDelaySec
				$waitUntil = (Get-Date).AddSeconds($TrimWaitSec)
				do {
					Assert-Running
					$trimmed = @(docker logs "$run-oracle" 2>&1) -match '^\[oracle\] trimmed while mixed'
					if (-not $trimmed) { Start-Sleep -Seconds 5 }
				} while (-not $trimmed -and (Get-Date) -lt $waitUntil)
				Write-Step $(if ($trimmed) { 'a WAL was trimmed while two versions were up' } else { "no WAL was trimmed within ${TrimWaitSec}s while two versions were up" })
				if ($SplitWhileMixed) {
					Write-Step 'one shard split while two versions are up'
					Invoke-Docker exec "$run-oracle" touch /tmp/split-once | Out-Null
					$splitUntil = (Get-Date).AddMinutes(3)
					while (-not (@(docker logs "$run-oracle" 2>&1) -match '^\[oracle\] structural split-while-mixed done')) {
						Assert-Running
						if ((Get-Date) -gt $splitUntil) { throw 'The shard split while two versions are up did not end within 3 minutes.' }
						Start-Sleep -Seconds 1
					}
					Write-Step 'the shard split is over'
					$waitUntil = (Get-Date).AddSeconds($TrimWaitSec)
				}
				if ($BulkAppends) {
					Invoke-BulkAppends
					$waitUntil = (Get-Date).AddSeconds($TrimWaitSec)
				}
				if ($DivisionKills -gt 0) {
					Invoke-KillAfterDivision
					$waitUntil = (Get-Date).AddSeconds($TrimWaitSec)
				}
				if ($FirstPace -gt 0 -and $PaceUntilTrimmed) {
					Invoke-Docker exec "$run-oracle" touch /tmp/full-load | Out-Null
					Write-Step 'full load'
				}
				do {
					Assert-Running
					$said = @(docker logs --tail 60 "$run-oracle" 2>&1)
					$refills = [int]([regex]::Matches(($said -match ' ok: ' | Select-Object -Last 1), ' refill=(\d+)') | ForEach-Object { $_.Groups[1].Value } | Select-Object -Last 1)
					$log = [int]([regex]::Matches(($said -match 'log records per partition' | Select-Object -Last 1), ' first=(\d+)') | ForEach-Object { $_.Groups[1].Value } | Select-Object -Last 1)
					$loaded = $refills -ge $MinRefills -and $log -ge $MinLog
					if (-not $loaded) { Start-Sleep -Seconds 5 }
				} while (-not $loaded -and (Get-Date) -lt $waitUntil)
				if ($MinRefills -gt 0 -or $MinLog -gt 0) { Write-Step "the second tree was refilled $refills times, and the first has $log log records per partition" }
				$structural = 'due'
			}
			Wait-Running $SoakSec
		}
		if ($RacesAfterUpgrade -and @($silos.Values | Where-Object Tag -ne $steps[-1].Tag).Count -eq 0) {
			Invoke-Docker exec "$run-oracle" touch /tmp/races | Out-Null
			Write-Step 'races from here on'
		}
		if ($structural -eq 'due' -and -not $NoStructural -and ($replacements -eq 1 -or ($StructuralAfterUpgrade -and $step -eq $steps[-1]))) {
			if ($StructuralAfterUpgrade) {
				foreach ($silo in $silos.Values) { Invoke-Docker exec $silo.Container touch /tmp/auto-structure | Out-Null }
				Write-Step 'automatic shard splits and merges are on'
			}
			Request-Structural
			$structural = 'requested'
		}
		Wait-Running $HoldSec
	}

	if ($KillDuringSwitch) { Invoke-KillDuringSwitch }

	Invoke-Docker exec "$run-oracle" touch /tmp/stop | Out-Null
	Write-Step 'workload stopping; checking'
	$deadline = (Get-Date).AddSeconds($ChecksTimeoutSec)
	$restarted = 0
	while ((docker inspect -f '{{.State.Running}}' "$run-oracle") -eq 'true') {
		if ((Get-Date) -gt $deadline) { throw "The checks did not finish within ${ChecksTimeoutSec}s." }
		if ($restarted -lt $Restarts -and ((docker logs --tail 5 "$run-oracle" 2>&1) -match "^\[oracle\] waiting for restart $($restarted + 1)$")) {
			$restarted++
			Invoke-Docker cp "$run-oracle`:/tmp/oracle-model.json" (Join-Path $outDir 'oracle-model.json') | Out-Null
			# Frozen silos and their storage are what a crash of every silo at once leaves.
			$containers = @($silos.Values.Container)
			if ($restarted -eq 1 -and -not $DivideOnly) {
				Invoke-Docker pause @containers | Out-Null
				Save-Storage 'crash'
				Invoke-Docker unpause @containers | Out-Null
			}
			Invoke-Docker stop -t 90 @containers | Out-Null
			Write-Step "every silo stopped ($restarted of $Restarts)"
			if ($restarted -eq 1 -and -not $DivideOnly) { Save-Storage 'stopped' }
			foreach ($slot in 1..$SiloCount) { Start-Silo $slot $silos[$slot].Tag }
			Invoke-Docker exec "$run-oracle" touch "/tmp/continue-$restarted" | Out-Null
			Write-Step 'every silo restarted'
		}
		Assert-Silos
		Start-Sleep -Seconds 2
	}
	$exit = [int](docker inspect -f '{{.State.ExitCode}}' "$run-oracle")
}
finally {
	if ($memory) { $memory | Stop-Job -PassThru | Remove-Job -Force }
	foreach ($name in @(docker ps -a --filter "label=$label" --format '{{.Names}}' | Where-Object { $_ -notmatch '-(azurite|crash|stopped)-|-s\d+-g\d+$' })) {
		docker logs $name *> (Join-Path $outDir "$($name.Substring($run.Length + 1)).log")
	}
	foreach ($file in 'wal.tsv', 'wal-second.tsv', 'wal-divide.tsv', 'leaves.tsv', 'writes.tsv', 'oracle-model.json') { docker cp "$run-oracle`:/tmp/$file" (Join-Path $outDir $file) *> $null }
	if ($RecordWrites) {
		foreach ($name in @(docker ps -a --filter "label=$label" --format '{{.Names}}' | Where-Object { $_ -match '-s\d+-g\d+$' })) {
			$to = Join-Path $outDir "writes\$($name.Substring($run.Length + 1))"
			New-Item -ItemType Directory $to -Force | Out-Null
			docker cp "$name`:/tmp/writes/." $to *> $null
		}
	}
	if ($Restarts -gt 0 -and $null -ne $exit -and -not $DivideOnly) {
		$copyArgs = @{ Run = $run; ImageTag = $steps[-1].Tag; SiloCount = $SiloCount; OutRoot = $OutRoot; ReadPatienceSec = $ReadPatienceSec; OpenParallel = $OpenParallel; TimeoutSec = 1200 + 2 * $ReadPatienceSec }
		& (Join-Path $PSScriptRoot 'verify-upgrade-copy.ps1') @copyArgs -Copy crash
		if ($LASTEXITCODE -ne 0) { $exit = 1 }
	}
	# With -KeepContainers the silos go on, and a reader left behind would hold the caller's console open.
	$followers | Where-Object { -not $_.HasExited } | ForEach-Object { Stop-Process -Id $_.Id -ErrorAction SilentlyContinue }
	if (-not $KeepContainers) {
		$ids = @(docker ps -aq --filter "label=$label")
		if ($ids.Count -gt 0) { docker rm -f -v @ids *> $null }
		docker network rm $network *> $null
	}
}

Get-Content (Join-Path $outDir 'oracle.log') | Where-Object { $_ -match '^\[oracle\]( |   )(check=|period |placement |divisions |stopped |verdict=|  )' }
Write-Host "[upgrade] results in $outDir"

if ($exit -ne 0) { throw "The rolling upgrade failed its checks (exit $exit)." }
