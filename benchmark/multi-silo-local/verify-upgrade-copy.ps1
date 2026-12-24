<#
.SYNOPSIS
	Starts fresh silos on a copy of a rolling-upgrade run's storage and checks what they read.

.DESCRIPTION
	run-rolling-upgrade.ps1 saves the storage of its cluster twice, before it forces any
	rebuild: 'crash', while its silos were frozen, and 'stopped', after they had stopped
	gracefully. With -KeepContainers it keeps both. This copies one of them again, starts new
	silos on that second copy, and compares every key with the oracle's record of the run. The
	first copy is never written to, so this can be repeated, and with another -ImageTag.

	Exits 0 when every check passed.

.EXAMPLE
	./verify-upgrade-copy.ps1 -Run upg1222184217-s1 -Copy crash -ImageTag cand

.EXAMPLE
	./verify-upgrade-copy.ps1 -Run upg1222184217-s1 -Copy stopped -ImageTag v10.6.0 -ReadPatienceSec 1800 -OpenParallel 8 -LogSuffix _v106
#>
[CmdletBinding()]
param(
	[Parameter(Mandatory)] [string] $Run,
	[ValidateSet('crash', 'stopped')] [string] $Copy = 'crash',
	[Parameter(Mandatory)] [string] $ImageTag,
	[ValidateRange(1, 8)] [int] $SiloCount = 3,
	[int] $TimeoutSec = 1200,
	# Then rebuild every leaf from its snapshot and the WAL, and check again.
	[switch] $Rebuild,
	# Give the cluster this long to open every leaf first, and print how far it is; 0 does not wait.
	[ValidateRange(0, 7200)] [int] $ReadPatienceSec = 0,
	# How many groups of keys are asked for at once meanwhile. A shard answers its calls one after another.
	[ValidateRange(1, 64)] [int] $OpenParallel = 64,
	# Extra NAME=value variables for every silo.
	[string[]] $ExtraSiloEnv = @(),
	# Ends the names of the logs, so that two versions on the same copy keep theirs apart.
	[ValidatePattern('^[a-z0-9_.-]{0,30}$')] [string] $LogSuffix = '',
	[switch] $KeepContainers,
	[string] $OutRoot = (Join-Path $PSScriptRoot '..\.run\msl')
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$outDir = (Resolve-Path (Join-Path $OutRoot $Run)).ProviderPath -replace '^\\\\\?\\', ''
$name = "$Run-$Copy-$((Get-Date).ToUniversalTime().ToString('HHmmss'))"
$label = "lattice.msl.run=$name"
$walAccounts = (Get-Content (Join-Path $outDir 'meta.json') -Raw | ConvertFrom-Json -AsHashtable)['walAccounts'] ?? 1
$storageRoles = @('state', 'wal') + @(if ($walAccounts -gt 1) { 1..($walAccounts - 1) | ForEach-Object { "wal$_" } })

function Invoke-Docker {
	$output = & docker @args 2>&1
	if ($LASTEXITCODE -ne 0) { throw "docker $($args[0]) $($args[1]) failed: $output" }
	$output
}

$accountKey = 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='
function Get-AzuriteConn([string] $hostName) {
	"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=$accountKey;TableEndpoint=http://${hostName}:10002/devstoreaccount1;"
}

$exit = 1
try {
	foreach ($role in $storageRoles) {
		Invoke-Docker run -d --name "$name-$role" --network "$Run-net" --label $label mcr.microsoft.com/azure-storage/azurite:latest `
			azurite-table --tableHost 0.0.0.0 --inMemoryPersistence --skipApiVersionCheck --loose --silent | Out-Null
		foreach ($try in 1..60) { docker exec "$name-$role" nc -z 127.0.0.1 10002 *> $null; if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 1 }
		Invoke-Docker run --rm --network "$Run-net" --label $label -e "UPGRADE_COPY_FROM=$(Get-AzuriteConn "$Run-$Copy-$role")" -e "UPGRADE_COPY_TO=$(Get-AzuriteConn "$name-$role")" lattice-upgrade-oracle:local | Out-Null
	}

	# A cluster id of its own: the copied membership table names silos that are gone, and a
	# new cluster would otherwise wait for them to be declared dead.
	$shared = @("UPGRADE_CLUSTER_ID=$name", "UPGRADE_STATE_CONN=$(Get-AzuriteConn "$name-state")")
	foreach ($slot in 1..$SiloCount) {
		$envArgs = @($shared + "UPGRADE_WAL_CONN=$(Get-AzuriteConn "$name-wal")" + "UPGRADE_WAL_EXTRA_CONNS=$(@($storageRoles | Where-Object { $_ -match '^wal\d$' } | ForEach-Object { Get-AzuriteConn "$name-$_" }) -join '|')" + "UPGRADE_SILO_NAME=$ImageTag-s$slot-g1" + $ExtraSiloEnv | ForEach-Object { '-e'; $_ })
		Invoke-Docker run -d --name "$name-s$slot" --network "$Run-net" --label $label --cpus 2 --memory 3g @envArgs "lattice-upgrade-silo:$ImageTag" | Out-Null
	}
	$envArgs = @($shared + 'UPGRADE_MODEL=/run-record/oracle-model.json' + 'UPGRADE_STAGE=-of-copy' + "UPGRADE_REBUILD=$([int][bool]$Rebuild)" + "UPGRADE_READ_PATIENCE_SEC=$ReadPatienceSec" + "UPGRADE_OPEN_PARALLEL=$OpenParallel" | ForEach-Object { '-e'; $_ })
	Start-Sleep -Seconds 15
	Invoke-Docker run -d --name "$name-oracle" --network "$Run-net" --label $label -v "${outDir}:/run-record:ro" @envArgs lattice-upgrade-oracle:local | Out-Null
	$deadline = (Get-Date).AddSeconds($TimeoutSec)
	while ((docker inspect -f '{{.State.Running}}' "$name-oracle") -eq 'true') {
		if ((Get-Date) -gt $deadline) { throw "The checks of the copy did not finish within ${TimeoutSec}s." }
		Start-Sleep -Seconds 2
	}
	$exit = [int](docker inspect -f '{{.State.ExitCode}}' "$name-oracle")
}
finally {
	foreach ($part in @('oracle') + @(1..$SiloCount | ForEach-Object { "s$_" })) { docker logs "$name-$part" *> (Join-Path $outDir "copy-$Copy$LogSuffix-$part.log") }
	if (-not $KeepContainers) {
		$ids = @(docker ps -aq --filter "label=$label")
		if ($ids.Count -gt 0) { docker rm -f -v @ids *> $null }

	}
}

Get-Content (Join-Path $outDir "copy-$Copy$LogSuffix-oracle.log") | Where-Object { $_ -match '^\[oracle\] (check=|verdict=|  )' }
exit $exit
