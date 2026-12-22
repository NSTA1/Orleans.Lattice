<#
.SYNOPSIS
	Runs one local multi-silo cohort: N silos, sharded Azurite storage with
	injected latency, and the Layer 3 producer in Orleans-client mode.

.DESCRIPTION
	A local, Docker-only counterpart of azure-throughput/scripts/run-cohort-aca.ps1.
	It uses the same silo and producer binaries and the same Layer 3
	configuration (cluster ingest mode, per-silo offered load and flush
	concurrency, 64 shards, 16 WAL partitions), so the shape of a scaling curve
	can be reproduced and A/B-tested without Azure.

	Storage is split across several Azurite instances, because each Azurite is a
	single Node.js process and would otherwise become the bottleneck:

	  <run>-azurite-gs      clustering table and grain state
	  <run>-azurite-w0..wK  one per WAL account; the producer spreads the tree's
	                        WAL partitions round-robin across them (acct0 is the
	                        default provider, acct1.. are keyed providers)

	Every Azurite gets a netem egress delay (-StorageLatencyMs) so a storage
	round trip costs roughly what an Azure Storage account's server latency
	does, instead of the sub-millisecond loopback Azurite gives by default.

	Every cohort starts on fresh, in-memory storage and a fresh cluster id, and
	removes only the containers and network it labelled itself
	(lattice.msl.run=<run>): local estates from other sessions share the Docker
	daemon, so nothing here filters by name prefix or prunes.

	Outputs land in benchmark/.run/msl/<run>/: producer.log, silo-<i>.log,
	stats.csv (docker stats samples) and summary.json (see Get-CohortSummary.ps1).

.EXAMPLE
	./run-cohort.ps1 -SiloCount 2 -ImageTag base -CohortTag c1
#>
[CmdletBinding()]
param(
	[Parameter(Mandatory)] [ValidateRange(1, 8)] [int] $SiloCount,
	[string] $ImageTag = 'base',
	[ValidateSet('set-many', 'set-point', 'get-point', 'get-many', 'set-many-atomic', 'set-many-atomic-2', 'cross-tree-atomic-2', 'cross-tree-atomic-64')] [string] $WorkloadMode = 'set-many',
	[ValidateRange(1, 16)] [int] $WalAccounts = 16,
	[ValidateRange(1, 16)] [int] $GrainStateAccounts = 4,
	[ValidateRange(0, 200)] [int] $StorageLatencyMs = 7,
	[int] $VehiclesPerSilo = 4800,
	[int] $TickHz = 5,
	[int] $DurationSec = 45,
	[int] $BatchSize = 4096,
	[int] $FlushMs = 50,
	[int] $FlushConcurrencyPerSilo = 8,
	[int] $ShardCount = 64,
	[int] $WalPartitions = 16,
	[int] $ClientsPerSilo = 4,
	[int] $ResponseTimeoutSec = 420,
	[int] $WarmUpBudgetSec = 400,
	[int] $InFlightTailBudgetSec = 120,
	[int] $WalReplayQueueDepth = 64,
	[int] $SetManyFanOutBudgetSec = 30,
	[int] $WalAdmissionCallBudgetSec = 15,
	[int] $TxRegistryShards = 8,
	[double] $SiloCpus = 2,
	[string] $SiloMemory = '3g',
	[double] $ProducerCpus = 3,
	[string] $CohortTag = '',
	[string[]] $ExtraSiloEnv = @(),
	[string] $OutRoot = (Join-Path $PSScriptRoot '..\.run\msl'),
	[int] $ReadyTimeoutSec = 300,
	# Writes an EventPipe CPU-sampling trace per silo to <run>/trace-silo-<i>.nettrace
	# (finalised at the graceful stop below). Analyse with `dotnet-trace report`.
	# Producer BENCH_KEY_GROWTH=1: a fresh key per vehicle per tick, so leaves keep dividing.
	[switch] $KeyGrowth,
	[switch] $TraceSilo,
	[switch] $KeepContainers,
	# Estate scenario (#6917): -EstateTrees > 0 builds that many extra trees
	# with a WAL backlog (each key written -EstateRounds times) before the
	# measured window, and -EstateProbeRate > 0 runs foreground point reads and
	# writes against them during it. Estate trees keep library-default options,
	# so their WAL lands on the default account (w0) whatever -WalAccounts is.
	[ValidateRange(0, 999)] [int] $EstateTrees = 0,
	# netem delay while the estate is built; the Azurites switch to
	# -StorageLatencyMs once the producer reports the build done. -1 (the
	# default) keeps -StorageLatencyMs throughout.
	[ValidateRange(-1, 200)] [int] $EstateBuildLatencyMs = -1,
	[int] $EstateKeysPerTree = 2048,
	[int] $EstateRounds = 4,
	[int] $EstateBuildParallelism = 4,
	# Shards per estate tree (0 = library default, 64) and WAL accounts each
	# estate tree's partitions are spread across (1 = the default account, w0).
	[int] $EstateShardCount = 0,
	[ValidateRange(1, 16)] [int] $EstateWalAccounts = 1,
	[int] $EstateIdleSec = 0,
	[int] $EstateProbeRate = 0,
	[int] $EstateProbeConcurrency = 32,
	[ValidateRange(0, 100)] [int] $EstateProbeWritePercent = 50,
	[int] $EstateProbeTimeoutSec = 30,
	# Silo BENCH_GRAIN_COLLECTION_AGE_SEC; 0 keeps the Orleans default (15 min).
	[int] $GrainCollectionAgeSec = 0,
	# Structural scenario (#6947): closed-loop writers whose batches split leaves, or
	# whose rounds are range-deleted, beside background reads, writes, scans and atomic
	# batches. It replaces -WorkloadMode's workload and turns on the storage census, the
	# metrics dump and the timed-region report on the silos.
	[ValidateSet('off', 'split-batch', 'range-delete')] [string] $StructuralScenario = 'off',
	[ValidateRange(1, 256)] [int] $StructuralWriters = 1,
	[int] $StructuralBatchKeys = 32,
	[int] $StructuralValueBytes = 8192,
	[int] $StructuralRoundBatches = 8,
	[ValidateRange(0, 3600)] [int] $StructuralSettleSec = 20,
	# No background: the storage census then holds only the writers' own work.
	[switch] $StructuralNoBackground,
	# Extra NAME=value producer variables, as -ExtraSiloEnv is for the silos.
	[string[]] $ExtraProducerEnv = @()
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$stamp = (Get-Date).ToUniversalTime().ToString('MMddHHmmss')
$run = "msl$stamp-n$SiloCount" + $(if ($CohortTag) { "-$CohortTag" } else { '' })
$label = "lattice.msl.run=$run"
$network = "$run-net"
$outDir = Join-Path $OutRoot $run
New-Item -ItemType Directory -Force $outDir | Out-Null

$accountKey = 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='
function Get-AzuriteConn([string] $hostName) {
	"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=$accountKey;TableEndpoint=http://${hostName}:10002/devstoreaccount1;"
}

function Invoke-Docker {
	# A simple function (no param block) so tokens such as -d and -e reach docker
	# verbatim instead of binding as PowerShell parameters.
	$output = & docker @args 2>&1
	if ($LASTEXITCODE -ne 0) { throw "docker $($args[0]) $($args[1]) failed: $output" }
	$output
}

function Remove-RunContainers {
	$ids = @(docker ps -aq --filter "label=$label")
	if ($ids.Count -gt 0) { docker rm -f @ids *> $null }
	docker network rm $network *> $null
}

function Set-AzuriteLatency([string] $name, [int] $ms, [string] $verb) {
	Invoke-Docker run --rm --network "container:$name" --cap-add NET_ADMIN lattice-msl-netem:local `
		qdisc $verb dev eth0 root netem delay "${ms}ms" limit 100000 | Out-Null
}

# The estate scenario can build at one latency and measure at another.
$initialLatencyMs = if ($EstateTrees -gt 0 -and $EstateBuildLatencyMs -ge 0) { $EstateBuildLatencyMs } else { $StorageLatencyMs }
$latencySwitchPending = $initialLatencyMs -ne $StorageLatencyMs

$vehicleCount = $VehiclesPerSilo * $SiloCount
$flushConcurrency = $FlushConcurrencyPerSilo * $SiloCount
$clientCount = [Math]::Min(64, $ClientsPerSilo * $SiloCount)
$treeId = "msl-$WorkloadMode-n$SiloCount-$stamp"

$meta = [ordered]@{
	run = $run; siloCount = $SiloCount; imageTag = $ImageTag; workloadMode = $WorkloadMode
	walAccounts = $WalAccounts; grainStateAccounts = $GrainStateAccounts; storageLatencyMs = $StorageLatencyMs
	vehicleCount = $vehicleCount; tickHz = $TickHz; offeredKeysPerSec = $vehicleCount * $TickHz
	durationSec = $DurationSec; batchSize = $BatchSize; flushConcurrency = $flushConcurrency
	shardCount = $ShardCount; walPartitions = $WalPartitions; clientCount = $clientCount
	siloCpus = $SiloCpus; siloMemory = $SiloMemory; producerCpus = $ProducerCpus
	revision = (docker image inspect "lattice-msl-silo:$ImageTag" --format '{{ index .Config.Labels "lattice.msl.revision" }}' 2>$null)
	extraSiloEnv = $ExtraSiloEnv; keyGrowth = [bool]$KeyGrowth; startedUtc = (Get-Date).ToUniversalTime().ToString('o')
	estateTrees = $EstateTrees; estateKeysPerTree = $EstateKeysPerTree; estateRounds = $EstateRounds; estateBuildLatencyMs = $EstateBuildLatencyMs; estateShardCount = $EstateShardCount; estateWalAccounts = $EstateWalAccounts
	estateIdleSec = $EstateIdleSec; estateProbeRate = $EstateProbeRate; estateProbeWritePercent = $EstateProbeWritePercent
	grainCollectionAgeSec = $GrainCollectionAgeSec; extraProducerEnv = $ExtraProducerEnv
	structuralScenario = $StructuralScenario; structuralWriters = $StructuralWriters; structuralBatchKeys = $StructuralBatchKeys
	structuralValueBytes = $StructuralValueBytes; structuralRoundBatches = $StructuralRoundBatches
	structuralSettleSec = $StructuralSettleSec; structuralNoBackground = [bool]$StructuralNoBackground
}
$meta | ConvertTo-Json | Set-Content (Join-Path $outDir 'meta.json') -Encoding utf8
Write-Host "[msl] run=$run n=$SiloCount tag=$ImageTag ($($meta.revision)) workload=$WorkloadMode offered=$($vehicleCount * $TickHz) keys/s walAccounts=$WalAccounts latency=${StorageLatencyMs}ms" -ForegroundColor Cyan

$statsJob = $null
try {
	Invoke-Docker network create --label $label $network | Out-Null

	# Storage: one Azurite for clustering + grain-state account 0, one per further
	# grain-state account, and one per WAL account. Azurite is single-threaded, so
	# grain state on a single instance bounds the saga workloads.
	$azurites = @("$run-azurite-gs") + @(if ($GrainStateAccounts -gt 1) { 1..($GrainStateAccounts - 1) | ForEach-Object { "$run-azurite-g$_" } }) + @(0..($WalAccounts - 1) | ForEach-Object { "$run-azurite-w$_" })
	foreach ($name in $azurites) {
		Invoke-Docker run -d --name $name --hostname $name --network $network --label $label `
			mcr.microsoft.com/azure-storage/azurite:latest `
			azurite-table --tableHost 0.0.0.0 --inMemoryPersistence --skipApiVersionCheck --loose --silent | Out-Null
		if ($initialLatencyMs -gt 0 -or $latencySwitchPending) {
			Set-AzuriteLatency $name $initialLatencyMs 'add'
		}
	}
	foreach ($name in $azurites) {
		$deadline = (Get-Date).AddSeconds(60)
		while (-not ((docker logs $name 2>&1) -match 'successfully (started|listening)')) {
			if ((Get-Date) -gt $deadline) { throw "$name did not start listening." }
			Start-Sleep -Milliseconds 500
		}
	}

	$extraUris = @(if ($WalAccounts -gt 1) { 1..($WalAccounts - 1) | ForEach-Object { "http://$run-azurite-w${_}:10002/devstoreaccount1" } })
	$siloEnv = @(
		"BENCH_STORAGE_CONN=$(Get-AzuriteConn "$run-azurite-w0")",
		"BENCH_GRAIN_STATE_CONN=$(Get-AzuriteConn "$run-azurite-gs")",
		"BENCH_CLUSTERING_CONNECTION_STRING=$(Get-AzuriteConn "$run-azurite-gs")",
		"BENCH_WAL_EXTRA_ACCOUNT_URIS=$($extraUris -join ';')",
		"BENCH_TREE_ID=$treeId",
		"BENCH_WORKLOAD_MODE=$WorkloadMode",
		"BENCH_BATCH_SIZE=$BatchSize",
		"BENCH_FLUSH_MS=$FlushMs",
		"BENCH_FLUSH_CONCURRENCY=$flushConcurrency",
		"BENCH_POINT_FANOUT=$FlushConcurrencyPerSilo",
		"BENCH_WAL_PARTITIONS=$WalPartitions",
		"BENCH_WAL_ACCOUNTS=$WalAccounts",
		"BENCH_VEHICLE_COUNT=$vehicleCount",
		"BENCH_RESPONSE_TIMEOUT_SEC=$ResponseTimeoutSec",
		"BENCH_WAL_REPLAY_QUEUE_DEPTH=$WalReplayQueueDepth",
		"BENCH_SET_MANY_FANOUT_BUDGET_SEC=$SetManyFanOutBudgetSec",
		"BENCH_WAL_ADMISSION_CALL_BUDGET_SEC=$WalAdmissionCallBudgetSec",
		"BENCH_TX_REGISTRY_SHARDS=$TxRegistryShards",
		"BENCH_CLUSTER_ID=$run",
		"BENCH_EXPECTED_SILOS=$SiloCount",
		'BENCH_SHARD_COUNT=0',
		'BENCH_CLUSTERING=azuretable',
		'BENCH_INGEST_MODE=cluster',
		'BENCH_TOTAL_DURATION_SEC=0'
	)
	for ($i = 1; $i -lt $WalAccounts; $i++) { $siloEnv += "BENCH_WAL_EXTRA_ACCOUNT_CONN_$i=$(Get-AzuriteConn "$run-azurite-w$i")" }
	$siloEnv += "BENCH_GRAIN_STATE_ACCOUNTS=$GrainStateAccounts"
	for ($i = 1; $i -lt $GrainStateAccounts; $i++) { $siloEnv += "BENCH_GRAIN_STATE_CONN_$i=$(Get-AzuriteConn "$run-azurite-g$i")" }
	if ($GrainCollectionAgeSec -gt 0) { $siloEnv += "BENCH_GRAIN_COLLECTION_AGE_SEC=$GrainCollectionAgeSec" }
	if ($StructuralScenario -ne 'off') { $siloEnv += 'BENCH_STORAGE_CENSUS_SEC=5', 'BENCH_METRICS_DUMP_SEC=5', 'LATTICE_BENCH_AWAIT_DIAG_MS=5000', 'BENCH_REGION_LATENCY_SEC=5' }
	foreach ($kv in $ExtraSiloEnv) {
		if ($kv -notmatch '^[A-Z0-9_]+=') { throw "ExtraSiloEnv entry '$kv' is not NAME=value." }
		$siloEnv += $kv
	}
	$envArgs = @($siloEnv | ForEach-Object { '-e'; $_ })

	for ($i = 1; $i -le $SiloCount; $i++) {
		$traceArgs = @()
		if ($TraceSilo) {
			$traceArgs = @('-v', "$((Resolve-Path $outDir).Path):/trace",
				'-e', 'DOTNET_EnableEventPipe=1',
				'-e', "DOTNET_EventPipeOutputPath=/trace/trace-silo-$i.nettrace",
				'-e', 'DOTNET_EventPipeConfig=Microsoft-DotNETCore-SampleProfiler:0:5,Microsoft-Windows-DotNETRuntime:0x1:4')
		}
		Invoke-Docker run -d --name "$run-silo-$i" --hostname "$run-silo-$i" --network $network --label $label `
			--cpus $SiloCpus --memory $SiloMemory @envArgs @traceArgs "lattice-msl-silo:$ImageTag" | Out-Null
	}

	$deadline = (Get-Date).AddSeconds($ReadyTimeoutSec)
	for ($i = 1; $i -le $SiloCount; $i++) {
		while (-not ((docker logs "$run-silo-$i" 2>&1) -match 'ingest mode=cluster')) {
			$state = docker inspect -f '{{.State.Running}}' "$run-silo-$i"
			if ($state -ne 'true') { throw "$run-silo-$i exited before it was ready; see its log." }
			if ((Get-Date) -gt $deadline) { throw "$run-silo-$i was not ready within ${ReadyTimeoutSec}s." }
			Start-Sleep -Seconds 1
		}
	}
	Write-Host "[msl] $SiloCount silo(s) ready" -ForegroundColor DarkGray

	$statsPath = Join-Path $outDir 'stats.csv'
	$statsJob = Start-Job -ArgumentList $run, $statsPath -ScriptBlock {
		param($run, $statsPath)
		'utc,name,cpu,mem' | Set-Content $statsPath
		while ($true) {
			$now = (Get-Date).ToUniversalTime().ToString('o')
			docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' |
				Where-Object { $_ -like "$run-*" } |
				ForEach-Object { "$now,$($_ -replace '%','' -replace ' / .*$','')" } |
				Add-Content $statsPath
			Start-Sleep -Seconds 2
		}
	}

	$prodEnv = @(
		'BENCH_PRODUCER_MODE=orleans-client',
		"BENCH_CLUSTERING_CONNECTION_STRING=$(Get-AzuriteConn "$run-azurite-gs")",
		"BENCH_CLUSTER_ID=$run",
		"BENCH_TREE_ID=$treeId",
		"BENCH_WORKLOAD_MODE=$WorkloadMode",
		"BENCH_DURATION_SEC=$DurationSec",
		"BENCH_VEHICLE_COUNT=$vehicleCount",
		"BENCH_TICK_HZ=$TickHz",
		"BENCH_BATCH_SIZE=$BatchSize",
		"BENCH_FLUSH_MS=$FlushMs",
		"BENCH_FLUSH_CONCURRENCY=$flushConcurrency",
		"BENCH_POINT_FANOUT=$FlushConcurrencyPerSilo",
		"BENCH_WAL_PARTITIONS=$WalPartitions",
		"BENCH_WAL_ACCOUNTS=$WalAccounts",
		"BENCH_WAL_EXTRA_ACCOUNT_URIS=$($extraUris -join ';')",
		"BENCH_SHARD_COUNT=$ShardCount",
		"BENCH_CLIENT_COUNT=$clientCount",
		"BENCH_INFLIGHT_TAIL_BUDGET_SEC=$InFlightTailBudgetSec",
		"BENCH_RESPONSE_TIMEOUT_SEC=$ResponseTimeoutSec",
		"BENCH_WARMUP_BUDGET_SEC=$WarmUpBudgetSec"
	)
	if ($KeyGrowth) { $prodEnv += 'BENCH_KEY_GROWTH=1' }
	if ($EstateTrees -gt 0) {
		$prodEnv += @(
			"BENCH_ESTATE_TREES=$EstateTrees",
			"BENCH_ESTATE_KEYS_PER_TREE=$EstateKeysPerTree",
			"BENCH_ESTATE_ROUNDS=$EstateRounds",
			"BENCH_ESTATE_BUILD_PARALLELISM=$EstateBuildParallelism",
			"BENCH_ESTATE_SHARD_COUNT=$EstateShardCount",
			"BENCH_ESTATE_WAL_ACCOUNTS=$EstateWalAccounts",
			"BENCH_ESTATE_IDLE_SEC=$EstateIdleSec",
			"BENCH_ESTATE_PROBE_RATE=$EstateProbeRate",
			"BENCH_ESTATE_PROBE_CONCURRENCY=$EstateProbeConcurrency",
			"BENCH_ESTATE_PROBE_WRITE_PERCENT=$EstateProbeWritePercent",
			"BENCH_ESTATE_PROBE_TIMEOUT_SEC=$EstateProbeTimeoutSec"
		)
	}
	if ($StructuralScenario -ne 'off') {
		$prodEnv += @(
			"BENCH_STRUCTURAL_SCENARIO=$StructuralScenario",
			"BENCH_STRUCTURAL_WRITERS=$StructuralWriters",
			"BENCH_STRUCTURAL_BATCH_KEYS=$StructuralBatchKeys",
			"BENCH_STRUCTURAL_VALUE_BYTES=$StructuralValueBytes",
			"BENCH_STRUCTURAL_ROUND_BATCHES=$StructuralRoundBatches",
			"BENCH_STRUCTURAL_SETTLE_SEC=$StructuralSettleSec"
		)
		if ($StructuralNoBackground) { $prodEnv += 'READ', 'WRITE', 'SCAN', 'SAGA', 'READBACK' | ForEach-Object { "BENCH_STRUCTURAL_${_}_RATE=0" } }
	}
	foreach ($kv in $ExtraProducerEnv) {
		if ($kv -notmatch '^[A-Z0-9_]+=') { throw "ExtraProducerEnv entry '$kv' is not NAME=value." }
		$prodEnv += $kv
	}
	$prodArgs = @($prodEnv | ForEach-Object { '-e'; $_ })
	Invoke-Docker run -d --name "$run-producer" --network $network --label $label --cpus $ProducerCpus `
		@prodArgs "lattice-msl-producer:$ImageTag" | Out-Null

	# The estate build has no fixed duration: allow it an hour on top of its idle wait.
	$estateAllowance = if ($EstateTrees -gt 0) { 3600 + $EstateIdleSec } else { 0 }
	$ceiling = (Get-Date).AddSeconds($DurationSec + $WarmUpBudgetSec + $InFlightTailBudgetSec + 300 + $estateAllowance + (2 * $StructuralSettleSec))
	while ((docker inspect -f '{{.State.Running}}' "$run-producer") -eq 'true') {
		if ((Get-Date) -gt $ceiling) { Write-Warning '[msl] producer exceeded its ceiling; stopping it.'; docker stop "$run-producer" *> $null; break }
		if ($latencySwitchPending -and ((docker logs --tail 200 "$run-producer" 2>&1) -match '\] estate-build trees=')) {
			foreach ($name in $azurites) { Set-AzuriteLatency $name $StorageLatencyMs 'change' }
			$latencySwitchPending = $false
			Write-Host "[msl] estate built; storage latency ${initialLatencyMs}ms -> ${StorageLatencyMs}ms" -ForegroundColor DarkGray
		}
		Start-Sleep -Seconds 2
	}
}
finally {
	if ($statsJob) { Stop-Job $statsJob; Remove-Job $statsJob -Force }
	docker logs "$run-producer" *> (Join-Path $outDir 'producer.log')
	# Graceful stop first: it lets a -TraceSilo EventPipe session finalise.
	$siloNames = @(1..$SiloCount | ForEach-Object { "$run-silo-$_" })
	docker stop -t 30 @siloNames *> $null
	for ($i = 1; $i -le $SiloCount; $i++) { docker logs "$run-silo-$i" *> (Join-Path $outDir "silo-$i.log") }
	if (-not $KeepContainers) { Remove-RunContainers }
}

$summary = & (Join-Path $PSScriptRoot 'Get-CohortSummary.ps1') -RunDir $outDir
$summary | ConvertTo-Json -Depth 6 | Set-Content (Join-Path $outDir 'summary.json') -Encoding utf8
$summary
