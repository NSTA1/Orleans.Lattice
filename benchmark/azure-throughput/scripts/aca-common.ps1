<#
	Shared helpers for the multi-silo ("Layer 3") Azure Container Apps rig.

	Dot-sourced by deploy-aca.ps1, run-cohort-aca.ps1 and by
	benchmark/performance-report.ps1's Layer 3 path, so naming, the Azure CLI
	invocation convention, the run-context file format and - most importantly -
	the teardown ownership guard all have exactly one definition.
#>

Set-StrictMode -Version Latest

# Storage-side cohort telemetry parsing (Format-StorageMetricsLine and friends).
. (Join-Path $PSScriptRoot '_storage-metrics.ps1')
. (Join-Path $PSScriptRoot '_silo-resources.ps1')

# Tag stamped on every resource group this rig creates. Invoke-AcaTeardown
# will not delete a group that does not carry it.
$script:AcaRunTagName = 'latticeBenchRun'
$AcaRunTagName = $script:AcaRunTagName

function Get-AcaRunRoot {
	<#
	.SYNOPSIS
		Directory holding per-run artefacts (context file, harvested logs).
	#>
	$root = Join-Path (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path '.run/aca'
	if (-not (Test-Path $root)) { New-Item -ItemType Directory -Path $root -Force | Out-Null }
	return $root
}

function Get-AcaNames {
	<#
	.SYNOPSIS
		Derive every resource name for a run from its prefix.
	.DESCRIPTION
		Storage accounts and container registries accept only lower-case
		alphanumerics and must be globally unique, so they get a sanitised,
		length-clamped form of the prefix. Everything else can carry the
		readable 'kind-prefix' shape.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][string] $NamePrefix
	)
	$flat = ($NamePrefix -replace '[^a-zA-Z0-9]', '').ToLowerInvariant()
	if ($flat.Length -lt 3) { throw "NamePrefix '$NamePrefix' has fewer than 3 alphanumeric characters." }
	if ($flat.Length -gt 16) { $flat = $flat.Substring(0, 16) }

	return [ordered]@{
		Flat        = $flat
		Rg          = "rg-$NamePrefix"
		Storage     = "st$flat"
		Acr         = "acr$flat"
		Workspace   = "log-$NamePrefix"
		Env         = "env-$NamePrefix"
		SiloApp     = "silo-$NamePrefix"
		ProducerJob = "prod-$NamePrefix"
	}
}

function Get-AcaWalAccountName {
	<#
	.SYNOPSIS
		Name of extra WAL storage account $Index (1-based) for a rig.
	.DESCRIPTION
		Account 0 is the rig's primary account (Get-AcaNames .Storage), which
		also holds the clustering table and grain state. Extra accounts carry
		only WAL partitions. 'st' + up to 16 flat chars + 'w' + one digit stays
		within the 24-character account-name limit.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][string] $NamePrefix,
		[Parameter(Mandatory)][ValidateRange(1, 7)][int] $Index
	)
	return "$((Get-AcaNames -NamePrefix $NamePrefix).Storage)w$Index"
}

function Get-AcaCohortStorageAccounts {
	<#
	.SYNOPSIS
		The storage accounts a cohort spreading its WAL over $WalAccounts
		accounts touches, with the role each plays: 'wal0' (the primary, which
		also holds clustering and grain state) then 'wal1'.. for the extras.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[ValidateRange(1, 8)][int] $WalAccounts = 1
	)
	$list = @([pscustomobject]@{ Name = [string]$Context.storage; Role = 'wal0' })
	$extras = @(Get-AcaContextWalExtraAccounts -Context $Context)
	for ($i = 1; $i -lt $WalAccounts -and $i -le $extras.Count; $i++) {
		$list += [pscustomobject]@{ Name = [string]$extras[$i - 1].name; Role = "wal$i" }
	}
	return $list
}

function Get-AcaContextWalExtraAccounts {
	<#
	.SYNOPSIS
		The extra WAL accounts deploy-aca.ps1 -WalAccountCount provisioned, in
		index order, as recorded in the run context ({ name, tableUri }).
		Empty for a rig provisioned without them, or before they existed.
	#>
	[CmdletBinding()] param([Parameter(Mandatory)][System.Collections.IDictionary] $Context)
	if (-not $Context.Contains('walExtraAccounts') -or $null -eq $Context['walExtraAccounts']) { return @() }
	return @($Context['walExtraAccounts'] | Where-Object { $_ })
}

function Invoke-Az {
	<#
	.SYNOPSIS
		Run `az` with the supplied argument array and throw on a non-zero exit.
	.DESCRIPTION
		The Azure CLI reports failure through the exit code, not through a
		PowerShell exception, so an unchecked call silently continues after an
		error and the fault surfaces much later as a confusing missing
		resource. Every az call in this rig goes through here.

		-PassthruOutput streams output to the host instead of capturing it,
		for long operations (image builds) whose progress the operator needs
		to see.

		-TransientRetries N re-runs a call that failed with a transient CLI or
		service fault (Test-AzTransientFailure) up to N more times, 10 s apart
		and growing. Pass it ONLY for idempotent calls: a CLI fault can hide a
		call the service applied, so retrying `containerapp update` (which
		mints a revision and would tear down the cluster the cohort just
		formed) or `job start` (a second execution) is wrong; those two go
		through Invoke-AcaSiloUpdate and Start-AcaJobExecution, which
		reconcile against the service's state instead. One transient
		`az containerapp job update` fault ("The command failed with an
		unexpected error ... Expecting property name enclosed in double
		quotes") cost a Layer 3 cohort before this existed.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][string[]] $AzArgs,
		[switch] $PassthruOutput,
		[switch] $AllowFailure,
		[ValidateRange(0, 5)][int] $TransientRetries = 0
	)
	if ($TransientRetries -gt 0 -and -not $PassthruOutput) {
		for ($attempt = 0; ; $attempt++) {
			$out = & az @AzArgs 2>&1
			$code = $LASTEXITCODE
			if ($code -eq 0 -or $attempt -ge $TransientRetries -or -not (Test-AzTransientFailure -Output @($out))) { break }
			$wait = 10 * ($attempt + 1)
			Write-Warning "[aca] az $($AzArgs[0..([Math]::Min(2, $AzArgs.Count - 1))] -join ' ') failed transiently (exit $code); retrying in $wait s ($($attempt + 1)/$TransientRetries)"
			Start-Sleep -Seconds $wait
		}
		$global:LASTEXITCODE = $code
		return (Complete-AzOutput -AzArgs $AzArgs -Out $out -Code $code -AllowFailure:$AllowFailure)
	}
	if ($PassthruOutput) {
		& az @AzArgs
		$code = $LASTEXITCODE
		if ($code -ne 0 -and -not $AllowFailure) { throw "az $($AzArgs -join ' ') failed (exit $code)" }
		return $null
	}
	$out = & az @AzArgs 2>&1
	$code = $LASTEXITCODE
	return (Complete-AzOutput -AzArgs $AzArgs -Out $out -Code $code -AllowFailure:$AllowFailure)
}

function Test-AzTransientFailure {
	<#
	.SYNOPSIS
		Whether a failed az call's output names a fault worth retrying: a CLI
		crash on a malformed response, a dropped connection, or a throttled,
		unavailable or timed-out service.
	#>
	[CmdletBinding()] param([AllowNull()][AllowEmptyCollection()][object[]] $Output)
	$text = (@($Output) | ForEach-Object { [string]$_ }) -join "`n"
	# 10054 / "forcibly closed" is the Windows form of a connection reset, and
	# it has been observed inside the CLI's own status poll after the service
	# had already accepted the request (see Invoke-AcaSiloUpdate).
	return ($text -match 'The command failed with an unexpected error|Connection aborted|ConnectionResetError|Connection reset|WinError 10054|forcibly closed by the remote host|RemoteDisconnected|IncompleteRead|ChunkedEncodingError|Max retries exceeded|\((TooManyRequests|ServiceUnavailable|InternalServerError|GatewayTimeout|BadGateway)\)|Read timed out|timed out')
}

function Complete-AzOutput {
	<#
	.SYNOPSIS
		Invoke-Az's result handling: throw on failure unless -AllowFailure,
		otherwise return the output stripped of the CLI's warning chatter.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][string[]] $AzArgs,
		[AllowNull()][AllowEmptyCollection()][object[]] $Out,
		[int] $Code,
		[switch] $AllowFailure
	)
	if ($Code -ne 0 -and -not $AllowFailure) {
		throw "az $($AzArgs -join ' ') failed (exit $Code): $($Out -join [Environment]::NewLine)"
	}
	# Drop the CLI's own diagnostic chatter before returning. `az containerapp`
	# unconditionally prints
	#     WARNING: The behavior of this command has been altered by the
	#     following extension: containerapp
	# on the SAME stream we capture, so a `--query ... -o tsv` call that should
	# yield one bare value yields the warning line followed by the value. That
	# is not a cosmetic problem: the caller does `.Trim()` and stores the
	# result, and the warning silently becomes the "value" - an environment id
	# that is actually a sentence, persisted into the run context and only
	# discovered when something downstream tries to use it. Strip here, once,
	# rather than at each of the couple of dozen call sites.
	$clean = @($out | Where-Object {
		$line = [string]$_
		$line -notmatch '^\s*WARNING:\s' -and $line -notmatch '^\s*$'
	})
	if (@($out).Count -gt 0 -and $clean.Count -eq 0) { return '' }
	return ($clean -join [Environment]::NewLine)
}

function Test-AzGroupExists {
	[CmdletBinding()] param([Parameter(Mandatory)][string] $Name)
	$r = Invoke-Az @('group', 'exists', '--name', $Name) -AllowFailure
	return ($r.Trim() -eq 'true')
}

function Test-AzResourceExists {
	<#
	.SYNOPSIS
		Existence probe for the handful of resource kinds this rig creates.
	.DESCRIPTION
		Makes every create step idempotent, so a run interrupted part-way can
		be resumed with -ReuseRg rather than restarted from an empty group.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][ValidateSet('storage','acr','acaenv','acaapp','acajob','workspace')][string] $Kind,
		[Parameter(Mandatory)][string] $Name,
		[Parameter(Mandatory)][string] $ResourceGroup
	)
	# Log Analytics is the odd one out: its show verb takes --workspace-name,
	# not --name, so it cannot share the common tail below.
	if ($Kind -eq 'workspace') {
		Invoke-Az @('monitor', 'log-analytics', 'workspace', 'show',
			'--workspace-name', $Name, '--resource-group', $ResourceGroup, '-o', 'none') -AllowFailure | Out-Null
		return ($LASTEXITCODE -eq 0)
	}
	$cmd = switch ($Kind) {
		'storage' { @('storage', 'account', 'show') }
		'acr'     { @('acr', 'show') }
		'acaenv'  { @('containerapp', 'env', 'show') }
		'acaapp'  { @('containerapp', 'show') }
		'acajob'  { @('containerapp', 'job', 'show') }
	}
	Invoke-Az ($cmd + @('--name', $Name, '--resource-group', $ResourceGroup, '-o', 'none')) -AllowFailure | Out-Null
	return ($LASTEXITCODE -eq 0)
}

function Get-AcaResourceInventory {
	<#
	.SYNOPSIS
		One `az resource list` over a reused group, as a lookup keyed by
		"<type>|<name>" (lower-case) whose value is the resource id.
	.DESCRIPTION
		A -ReuseRg deploy used to probe each resource with its own `show`
		(5-7 s of CLI start-up each, a few dozen of them). One list answers
		every top-level existence question at once. A hit is authoritative for
		existence; a MISS is not proof of absence (child resources such as
		subnets and DNS links are not listed, and the list is a point-in-time
		snapshot), so callers fall back to the original probe on a miss.
		Returns $null when the list itself fails, which disables the cache.
	#>
	[CmdletBinding()] param([Parameter(Mandatory)][string] $ResourceGroup)
	$json = Invoke-Az @('resource', 'list', '-g', $ResourceGroup, '--query', '[].{n:name,t:type,id:id}', '-o', 'json') -AllowFailure
	if ($LASTEXITCODE -ne 0 -or -not "$json".Trim()) { return $null }
	return (ConvertTo-AcaResourceInventory -Resources @("$json" | ConvertFrom-Json))
}

function ConvertTo-AcaResourceInventory {
	[CmdletBinding()] param([AllowEmptyCollection()][object[]] $Resources)
	$map = @{}
	foreach ($r in @($Resources | Where-Object { $_ })) {
		$map["$($r.t)|$($r.n)".ToLowerInvariant()] = [string]$r.id
	}
	return $map
}

function Get-AcaInventoryId {
	<#
	.SYNOPSIS
		The cached resource id for (type, name), or $null on a miss or when no
		inventory was taken.
	#>
	[CmdletBinding()] param(
		[AllowNull()][hashtable] $Inventory,
		[Parameter(Mandatory)][string] $Type,
		[Parameter(Mandatory)][string] $Name
	)
	if ($null -eq $Inventory) { return $null }
	$key = "$Type|$Name".ToLowerInvariant()
	if ($Inventory.ContainsKey($key)) { return $Inventory[$key] }
	return $null
}

function Test-AcaRoleAssigned {
	<#
	.SYNOPSIS
		Whether a cached `role assignment list --all` result already holds
		(role, scope). A $null cache answers $false so the caller falls back
		to its own idempotent grant.
	#>
	[CmdletBinding()] param(
		[AllowNull()][AllowEmptyCollection()][object[]] $Assignments,
		[Parameter(Mandatory)][string] $Role,
		[Parameter(Mandatory)][string] $Scope
	)
	if ($null -eq $Assignments) { return $false }
	foreach ($a in @($Assignments | Where-Object { $_ })) {
		if ([string]$a.roleDefinitionName -ieq $Role -and ([string]$a.scope).TrimEnd('/') -ieq $Scope.TrimEnd('/')) { return $true }
	}
	return $false
}

function Test-AcaSiloWalWiringCurrent {
	<#
	.SYNOPSIS
		Whether an existing silo app (the parsed `containerapp show -o json`)
		already carries exactly the extra-WAL env this deploy would set.
	.DESCRIPTION
		On -ReuseRg the deploy used to re-run `containerapp update
		--set-env-vars` for the extra WAL accounts on every invocation. That
		update mints a revision which a rule-less app holds at one replica,
		so it then had to be parked again: minutes of churn that changed
		nothing when the wiring was already in place. This compares every
		desired NAME=VALUE pair (a `secretref:` value against the env entry's
		secretRef) with the first container's env and answers $true only when
		all match, so any drift - a new account, a changed URI list - still
		takes the update path.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)] $App,
		[Parameter(Mandatory)][string[]] $DesiredEnv
	)
	$containers = @($App.properties.template.containers)
	if ($containers.Count -eq 0) { return $false }
	$current = @{}
	foreach ($e in @($containers[0].env | Where-Object { $_ })) {
		$secretRef = if ($e.PSObject.Properties['secretRef']) { [string]$e.secretRef } else { '' }
		$value = if ($e.PSObject.Properties['value']) { [string]$e.value } else { '' }
		$current[[string]$e.name] = if ($secretRef) { "secretref:$secretRef" } else { $value }
	}
	foreach ($pair in $DesiredEnv) {
		$eq = $pair.IndexOf('=')
		if ($eq -lt 1) { return $false }
		$name = $pair.Substring(0, $eq)
		if (-not $current.ContainsKey($name) -or $current[$name] -cne $pair.Substring($eq + 1)) { return $false }
	}
	return $true
}

function Get-AcaProjectClosure {
	<#
	.SYNOPSIS
		Every project directory (repo-relative, '/'-separated) reachable from
		the given csprojs through ProjectReference, plus the directories of the
		MSBuild files (Directory.Build.*, Directory.Packages.props,
		NuGet.config, global.json) on each project's ancestor path.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][string] $RepoRoot,
		[Parameter(Mandatory)][string[]] $ProjectPaths
	)
	$root = [System.IO.Path]::GetFullPath($RepoRoot).TrimEnd('\', '/')
	$seen = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
	$queue = [System.Collections.Generic.Queue[string]]::new()
	foreach ($p in $ProjectPaths) { $queue.Enqueue([System.IO.Path]::GetFullPath((Join-Path $root $p))) }
	while ($queue.Count -gt 0) {
		$proj = $queue.Dequeue()
		if (-not $seen.Add($proj)) { continue }
		if (-not (Test-Path -LiteralPath $proj)) { throw "Project not found while staging the build context: $proj" }
		[xml]$xml = Get-Content -LiteralPath $proj -Raw
		foreach ($node in @($xml.SelectNodes("//*[local-name()='ProjectReference']"))) {
			$include = $node.GetAttribute('Include')
			if (-not $include) { continue }
			$queue.Enqueue([System.IO.Path]::GetFullPath((Join-Path (Split-Path $proj -Parent) ($include -replace '\\', '/'))))
		}
	}
	$paths = [System.Collections.Generic.SortedSet[string]]::new([StringComparer]::Ordinal)
	$buildFiles = @('Directory.Build.props', 'Directory.Build.targets', 'Directory.Packages.props', 'NuGet.config', 'nuget.config', 'global.json')
	foreach ($proj in $seen) {
		$dir = Split-Path $proj -Parent
		if (-not $dir.StartsWith($root, [StringComparison]::OrdinalIgnoreCase)) { throw "Project outside the repository: $proj" }
		[void]$paths.Add(($dir.Substring($root.Length).TrimStart('\', '/') -replace '\\', '/'))
		for ($d = $dir; $d.Length -ge $root.Length; $d = Split-Path $d -Parent) {
			foreach ($f in $buildFiles) {
				$candidate = Join-Path $d $f
				if (Test-Path -LiteralPath $candidate -PathType Leaf) {
					[void]$paths.Add(($candidate.Substring($root.Length).TrimStart('\', '/') -replace '\\', '/'))
				}
			}
			if ($d.Length -eq $root.Length) { break }
		}
	}
	return @($paths)
}

function New-AcaBuildContext {
	<#
	.SYNOPSIS
		Stage the minimal Docker build context for the silo and producer images
		into a fresh temporary directory, laid out exactly like the repository
		so the Dockerfiles' repo-root-relative paths still resolve.
	.DESCRIPTION
		`az acr build <repo root>` packs the context in Python, walking every
		file under the root and testing it against .dockerignore. On this
		repository that walk alone took ~5 minutes and was paid twice, once per
		image, before either build even queued. The two images need only their
		ProjectReference closure and the MSBuild files above it, so stage that
		(tracked plus untracked-but-not-ignored files, which is what a local
		build sees, and so excludes bin/obj) and pack the small copy instead.
		The repository .dockerignore is NOT copied: nothing it would exclude is
		staged, and az's translation of it has known quirks (see its header).
		Returns the staging directory; the caller removes it.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][string] $RepoRoot,
		[Parameter(Mandatory)][string[]] $ProjectPaths,
		[string] $Tag = 'ctx'
	)
	$closure = Get-AcaProjectClosure -RepoRoot $RepoRoot -ProjectPaths $ProjectPaths
	$listed = & git -C $RepoRoot ls-files -z --cached --others --exclude-standard -- @closure
	if ($LASTEXITCODE -ne 0) { throw "git ls-files failed (exit $LASTEXITCODE) while staging the build context." }
	$files = @(("$listed" -split "`0") | Where-Object { $_ } | Sort-Object -Unique)
	if ($files.Count -eq 0) { throw 'Staged build context is empty.' }
	$dest = Join-Path ([System.IO.Path]::GetTempPath()) "lattice-acr-$Tag-$([guid]::NewGuid().ToString('N').Substring(0, 8))"
	New-Item -ItemType Directory -Path $dest | Out-Null
	$copied = 0
	$bytes = 0L
	foreach ($rel in $files) {
		$src = Join-Path $RepoRoot $rel
		# A tracked file deleted in the working tree is still listed by --cached.
		if (-not (Test-Path -LiteralPath $src -PathType Leaf)) { continue }
		$target = Join-Path $dest $rel
		$parent = Split-Path $target -Parent
		if (-not (Test-Path -LiteralPath $parent)) { New-Item -ItemType Directory -Path $parent -Force | Out-Null }
		Copy-Item -LiteralPath $src -Destination $target
		$copied++
		$bytes += (Get-Item -LiteralPath $src).Length
	}
	Write-Host ("[aca] staged build context: {0} files, {1:N1} MB from {2} closure path(s) -> {3}" -f $copied, ($bytes / 1MB), $closure.Count, $dest) -ForegroundColor Cyan
	return $dest
}

function Start-AcaImageBuild {
	<#
	.SYNOPSIS
		Launch one `az acr build` in a background thread job, logging to a file.
	.DESCRIPTION
		The silo and producer builds are independent, so they run concurrently
		instead of back to back. --file is resolved against the job's working
		directory rather than the context argument, so the job runs from the
		context directory (a native process inherits the runspace location).
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][string] $Registry,
		[Parameter(Mandatory)][string] $Image,
		[Parameter(Mandatory)][string] $Dockerfile,
		[Parameter(Mandatory)][string] $ContextDir,
		[Parameter(Mandatory)][string] $LogPath
	)
	$azArgs = @('acr', 'build', '--registry', $Registry, '--image', $Image, '--file', $Dockerfile, '.')
	$job = Start-ThreadJob -Name "acr-build-$Image" -ArgumentList $ContextDir, $azArgs, $LogPath -ScriptBlock {
		param($dir, $azArgs, $log)
		Set-Location -LiteralPath $dir
		& az @azArgs *> $log
		$LASTEXITCODE
	}
	return [pscustomobject]@{ Image = $Image; Job = $job; Log = $LogPath; Started = Get-Date }
}

function Wait-AcaImageBuilds {
	<#
	.SYNOPSIS
		Wait for every build started by Start-AcaImageBuild and throw, naming
		each failed image and showing its log tail, if any of them failed.
	#>
	[CmdletBinding()] param([Parameter(Mandatory)][object[]] $Builds)
	$failed = @()
	foreach ($b in $Builds) {
		$result = @(Receive-Job -Job $b.Job -Wait -AutoRemoveJob -ErrorAction Continue)
		$code = if ($result.Count -gt 0 -and "$($result[-1])" -match '^-?\d+$') { [int]"$($result[-1])" } else { -1 }
		$elapsed = [int]((Get-Date) - $b.Started).TotalSeconds
		$tail = if (Test-Path -LiteralPath $b.Log) { @(Get-Content -LiteralPath $b.Log -Tail 15) } else { @('(no log)') }
		if ($code -eq 0) {
			Write-Host "[aca] image $($b.Image) built in ~${elapsed}s (log: $($b.Log))" -ForegroundColor Green
		} else {
			Write-Host "[aca] image $($b.Image) FAILED (exit $code) after ~${elapsed}s; log tail ($($b.Log)):" -ForegroundColor Red
			$tail | ForEach-Object { Write-Host "    $_" }
			$failed += $b.Image
		}
	}
	if ($failed.Count -gt 0) { throw "az acr build failed for: $($failed -join ', ')" }
}

function Assert-AcaRunGroup {
	<#
	.SYNOPSIS
		Prove a resource group was created by this rig for this prefix.
	.DESCRIPTION
		This is the blast-radius guard, and it is the reason every create path
		tags the group. Resource-group names are derived from an operator-
		supplied prefix, so a typo or a copy-pasted prefix can name a group
		that exists for a completely unrelated purpose. Deleting a group is
		irreversible and takes everything in it, so the rig refuses to act on
		any group that does not carry its own run tag with the matching value.

		Deliberately NOT a "does it look like one of ours" heuristic on the
		name: the whole failure mode being prevented is a name collision.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][string] $ResourceGroup,
		[Parameter(Mandatory)][string] $NamePrefix
	)
	if (-not (Test-AzGroupExists -Name $ResourceGroup)) {
		throw "Resource group $ResourceGroup does not exist."
	}
	$tag = Invoke-Az @(
		'group', 'show', '--name', $ResourceGroup,
		'--query', "tags.$script:AcaRunTagName", '-o', 'tsv'
	) -AllowFailure
	$tag = if ($null -eq $tag) { '' } else { $tag.Trim() }
	if ($tag -ne $NamePrefix) {
		throw ("Refusing to operate on resource group '$ResourceGroup': its '$script:AcaRunTagName' tag is " +
			"'$tag' but this run is '$NamePrefix'. This group was not created by this benchmark run. " +
			'Delete it by hand if you are certain.')
	}
}

function Get-AcaContextPath {
	[CmdletBinding()] param([Parameter(Mandatory)][string] $NamePrefix)
	return Join-Path (Get-AcaRunRoot) "$NamePrefix.context.json"
}

function Save-AcaContext {
	[CmdletBinding()] param([Parameter(Mandatory)][System.Collections.IDictionary] $Context)
	$path = Get-AcaContextPath -NamePrefix $Context.namePrefix
	$Context | ConvertTo-Json -Depth 8 | Set-Content -Path $path -Encoding utf8
	return $path
}

function Read-AcaContext {
	[CmdletBinding()] param([Parameter(Mandatory)][string] $NamePrefix)
	$path = Get-AcaContextPath -NamePrefix $NamePrefix
	if (-not (Test-Path $path)) { throw "No ACA run context at $path. Run deploy-aca.ps1 first." }
	$raw = Get-Content -Path $path -Raw | ConvertFrom-Json
	$ht = @{}
	foreach ($p in $raw.PSObject.Properties) { $ht[$p.Name] = $p.Value }
	return $ht
}

function Get-AcaStaleSiloEnvNames {
	<#
	.SYNOPSIS
		Names of silo env vars left over from an earlier cohort.
	.DESCRIPTION
		Returns every env var on the silo app that meets all three conditions:
		- the new $EnvVars set does not name it;
		- it is not secret-backed;
		- it is not in $PreserveEnvNames.
		Set-AcaSiloCount removes exactly these in the same update that
		applies the new set, so each cohort runs on only the configuration
		it states.

		The listing fails closed. If the app's env cannot be read, this
		throws rather than returning an empty list, because an empty list
		would silently keep whatever the earlier cohort pinned.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][string[]] $EnvVars,
		[string[]] $PreserveEnvNames = @()
	)
	$json = Invoke-Az @(
		'containerapp', 'show',
		'--name', $Context.siloApp,
		'--resource-group', $Context.resourceGroup,
		'--query', 'properties.template.containers[0].env',
		'-o', 'json'
	) -TransientRetries 3
	$current = @($json | ConvertFrom-Json)
	$wanted = @{}
	foreach ($kv in $EnvVars) { $wanted[($kv -split '=', 2)[0]] = $true }
	foreach ($n in $PreserveEnvNames) { $wanted[$n] = $true }
	$stale = foreach ($e in $current) {
		if ($null -eq $e) { continue }
		$hasSecret = $e.PSObject.Properties.Name -contains 'secretRef' -and $e.secretRef
		if ($hasSecret) { continue }
		if ($wanted.ContainsKey($e.name)) { continue }
		$e.name
	}
	return @($stale)
}

function Get-AcaActiveSiloRevisionNames {
	<#
	.SYNOPSIS
		Names of the silo app's active revisions. Fail-closed: throws when the
		list cannot be read, because "no active revisions" and "the list call
		failed" are opposite situations (see Set-AcaSiloCount).
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[string] $Purpose = 'listing'
	)
	for ($attempt = 1; $attempt -le 3; $attempt++) {
		# The list is a read, so transient faults are retried inside each
		# attempt as well as across attempts.
		$tsv = Invoke-Az @(
			'containerapp', 'revision', 'list',
			'--name', $Context.siloApp,
			'--resource-group', $Context.resourceGroup,
			'--all',
			'--query', "[?properties.active].name",
			'-o', 'tsv'
		) -AllowFailure -TransientRetries 2
		if ($LASTEXITCODE -eq 0) {
			return @(([string]$tsv -split "`r?`n") | ForEach-Object { $_.Trim() } | Where-Object { $_ })
		}
		Write-Warning "[aca] revision list failed (attempt $attempt/3) while $Purpose $($Context.siloApp); retrying"
		Start-Sleep -Seconds 5
	}
	throw "Could not enumerate active revisions for $($Context.siloApp) while $Purpose. Replicas may still be running and billing; check: az containerapp revision list -n $($Context.siloApp) -g $($Context.resourceGroup) --all"
}

function Invoke-AcaRevisionDeactivate {
	<#
	.SYNOPSIS
		Deactivate one silo revision, best-effort. Deactivation is idempotent
		(it mints nothing), so transient faults are retried; a persistent
		failure is left to the caller's authoritative replica wait.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][string] $Revision
	)
	Invoke-Az @(
		'containerapp', 'revision', 'deactivate',
		'--name', $Context.siloApp,
		'--resource-group', $Context.resourceGroup,
		'--revision', $Revision,
		'-o', 'none'
	) -AllowFailure -TransientRetries 2 | Out-Null
}

function Wait-AcaSiloDrained {
	<#
	.SYNOPSIS
		Block until the silo app reports zero running replicas, re-deactivating
		any revision that turns active meanwhile, and granting a slow drain
		extra time once every revision is confirmed inactive.
	.DESCRIPTION
		Two observed failures shaped this. A drain outlasted a 300 s deadline
		with the count still at 1, and the next park saw 0/0 at once, so the
		replicas were merely slow to stop. And a `containerapp update` that
		the CLI reported as failed (a connection reset in its status poll) had
		in fact landed, so its revision could turn active AFTER the park had
		listed and deactivated everything.

		So every -RevisitEvery polls while replicas remain, the active
		revisions are re-listed and any still active is deactivated again
		(idempotent). When -TimeoutSec expires and the latest listing showed
		no active revision, the deadline is extended once by -DrainGraceSec:
		nothing is left to do but wait. Otherwise, or when the grace also
		expires, it throws.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[int] $TimeoutSec = 300,
		[int] $DrainGraceSec = 300,
		[ValidateRange(1, 100)][int] $RevisitEvery = 6
	)
	$deadline = (Get-Date).AddSeconds($TimeoutSec)
	$graceGranted = $false
	$allInactive = $false
	$lastSeen = -1
	for ($poll = 1; ; $poll++) {
		$json = Invoke-Az @(
			'containerapp', 'replica', 'list',
			'--name', $Context.siloApp,
			'--resource-group', $Context.resourceGroup,
			'-o', 'json'
		) -AllowFailure
		$running = -1
		if ($LASTEXITCODE -eq 0) {
			$running = 0
			if ($json -and $json.Trim()) {
				try {
					$running = @(($json | ConvertFrom-Json) | Where-Object { $_.properties.runningState -eq 'Running' }).Count
				} catch { $running = -1 }
			}
		}
		if ($running -ne $lastSeen) {
			$shown = if ($running -lt 0) { '?' } else { "$running" }
			Write-Host "[aca]   replicas running: $shown/0" -ForegroundColor DarkGray
			$lastSeen = $running
		}
		if ($running -eq 0) { return }

		if ($poll % $RevisitEvery -eq 0) {
			try {
				$late = @(Get-AcaActiveSiloRevisionNames -Context $Context -Purpose 'draining')
				foreach ($rev in $late) {
					Write-Warning "[aca] revision $rev is active while parking $($Context.siloApp) (a late-landing update?); deactivating it again"
					Invoke-AcaRevisionDeactivate -Context $Context -Revision $rev
				}
				$allInactive = ($late.Count -eq 0)
			} catch {
				Write-Warning "[aca] could not re-check active revisions while draining: $_"
				$allInactive = $false
			}
		}

		if ((Get-Date) -ge $deadline) {
			if (-not $graceGranted -and $allInactive -and $DrainGraceSec -gt 0) {
				$graceGranted = $true
				$deadline = (Get-Date).AddSeconds($DrainGraceSec)
				Write-Warning "[aca] $($Context.siloApp) still drains $running replica(s) after ${TimeoutSec}s with every revision inactive; waiting up to ${DrainGraceSec}s more"
			} else {
				throw "Timed out after ${TimeoutSec}s$(if ($graceGranted) { " (+${DrainGraceSec}s drain grace)" }) waiting for $($Context.siloApp) to report 0 running replicas (last saw $lastSeen)."
			}
		}
		Start-Sleep -Seconds 5
	}
}

function Get-AcaSiloUpdateState {
	<#
	.SYNOPSIS
		The silo app's latest revision, provisioning state and pinned replica
		range - the evidence Invoke-AcaSiloUpdate reconciles against. Returns
		$null when the read fails (after transient retries).
	#>
	[CmdletBinding()] param([Parameter(Mandatory)][System.Collections.IDictionary] $Context)
	$json = Invoke-Az @(
		'containerapp', 'show',
		'--name', $Context.siloApp,
		'--resource-group', $Context.resourceGroup,
		'--query', '{rev:properties.latestRevisionName,state:properties.provisioningState,min:properties.template.scale.minReplicas,max:properties.template.scale.maxReplicas}',
		'-o', 'json'
	) -AllowFailure -TransientRetries 3
	if ($LASTEXITCODE -ne 0 -or -not $json -or -not $json.Trim()) { return $null }
	try { return ($json | ConvertFrom-Json) } catch { return $null }
}

function Invoke-AcaSiloUpdate {
	<#
	.SYNOPSIS
		Run the cohort's single `az containerapp update`, reconciling a
		transient CLI fault against the app's state instead of retrying it
		blindly.
	.DESCRIPTION
		The update is not idempotent: every applied call mints a revision, and
		a second one supersedes the cluster the first one formed (see
		Set-AcaSiloCount). But a transient fault does not mean the call was
		not applied. Observed: the PUT was accepted, then a connection reset
		(WinError 10054) hit the CLI's status poll, so az exited non-zero
		while revision --0000014 was minted and reached 1 replica. Treating
		that as failure aborted a healthy cohort; retrying it would have
		torn the cluster down.

		So on a transient fault this polls the app (Get-AcaSiloUpdateState):
		- latestRevisionName differs from the pre-update snapshot: the update
		  landed. Proceed.
		- provisioning still in progress: keep waiting.
		- provisioning settled, same revision, for -NotLandedConfirmations
		  consecutive polls: it did not land. Re-issue, up to -MaxAttempts
		  calls in total. Exception: a settled app already pinned at -Count
		  whose latest revision is active is the desired state (an update that
		  changed nothing mints no revision), so that also proceeds.
		Anything else - a non-transient failure, an unreadable state, a
		reconcile that times out - throws rather than guessing.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][string[]] $UpdateArgs,
		[Parameter(Mandatory)][int] $Count,
		[ValidateRange(1, 3)][int] $MaxAttempts = 2,
		[int] $ReconcileTimeoutSec = 600,
		[ValidateRange(1, 20)][int] $NotLandedConfirmations = 3,
		[int] $PollSec = 10
	)
	$before = Get-AcaSiloUpdateState -Context $Context
	if ($null -eq $before) {
		throw "Could not read $($Context.siloApp)'s latest revision before updating it, so a transient update fault could not be reconciled; refusing to update blind. Check: az containerapp show -n $($Context.siloApp) -g $($Context.resourceGroup)"
	}
	$beforeRev = [string]$before.rev
	for ($attempt = 1; $attempt -le $MaxAttempts; $attempt++) {
		$out = Invoke-Az $UpdateArgs -AllowFailure
		$code = $LASTEXITCODE
		if ($code -eq 0) { return }
		if (-not (Test-AzTransientFailure -Output @($out))) {
			throw "az $($UpdateArgs -join ' ') failed (exit $code): $out"
		}
		Write-Warning "[aca] containerapp update failed transiently (exit $code, attempt $attempt/$MaxAttempts); reconciling against latestRevisionName (was $beforeRev) instead of retrying"

		$verdict = $null
		$settledSame = 0
		$deadline = (Get-Date).AddSeconds($ReconcileTimeoutSec)
		while ($null -eq $verdict) {
			$now = Get-AcaSiloUpdateState -Context $Context
			if ($null -ne $now) {
				$state = [string]$now.state
				$settled = $state -in @('Succeeded', 'Failed', 'Canceled')
				if ([string]$now.rev -and [string]$now.rev -ne $beforeRev) {
					$verdict = 'landed'
					Write-Host "[aca]   update landed despite the fault: latest revision $($now.rev) (state $state, replicas $($now.min)-$($now.max))" -ForegroundColor DarkGray
				} elseif ($settled) {
					$settledSame++
					if ($settledSame -ge $NotLandedConfirmations) {
						$pinned = ("$($now.min)" -eq "$Count") -and ("$($now.max)" -eq "$Count")
						if ($state -eq 'Succeeded' -and $pinned -and (Test-AcaRevisionActive -Context $Context -Revision $beforeRev)) {
							$verdict = 'landed'
							Write-Host "[aca]   update was a no-op: $beforeRev is active and already pinned at $Count" -ForegroundColor DarkGray
						} else {
							$verdict = 'not-landed'
						}
					}
				} else {
					$settledSame = 0
				}
			}
			if ($null -eq $verdict) {
				if ((Get-Date) -ge $deadline) {
					throw "containerapp update of $($Context.siloApp) failed transiently and its outcome could not be determined within ${ReconcileTimeoutSec}s (latest revision still $beforeRev, last state $(if ($now) { $now.state } else { 'unreadable' })). Not retrying blind; check: az containerapp revision list -n $($Context.siloApp) -g $($Context.resourceGroup) --all"
				}
				Start-Sleep -Seconds $PollSec
			}
		}
		if ($verdict -eq 'landed') { return }
		Write-Warning "[aca] update provably did not land ($beforeRev still latest, provisioning settled); re-issuing"
	}
	throw "containerapp update of $($Context.siloApp) did not land after $MaxAttempts attempt(s), each failing transiently."
}

function Test-AcaRevisionActive {
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][string] $Revision
	)
	$r = Invoke-Az @(
		'containerapp', 'revision', 'show',
		'--name', $Context.siloApp,
		'--resource-group', $Context.resourceGroup,
		'--revision', $Revision,
		'--query', 'properties.active',
		'-o', 'tsv'
	) -AllowFailure -TransientRetries 2
	return ($LASTEXITCODE -eq 0 -and ([string]$r).Trim() -eq 'true')
}

function Get-AcaJobExecutionNames {
	<#
	.SYNOPSIS
		Names of the producer job's executions, or $null when the list cannot
		be read (after transient retries).
	#>
	[CmdletBinding()] param([Parameter(Mandatory)][System.Collections.IDictionary] $Context)
	$tsv = Invoke-Az @(
		'containerapp', 'job', 'execution', 'list',
		'--name', $Context.producerJob,
		'--resource-group', $Context.resourceGroup,
		'--query', '[].name',
		'-o', 'tsv'
	) -AllowFailure -TransientRetries 3
	if ($LASTEXITCODE -ne 0) { return $null }
	# The comma keeps an empty list (a job never run) from unrolling to $null,
	# which would read as an unreadable list.
	return , @(([string]$tsv -split "`r?`n") | ForEach-Object { $_.Trim() } | Where-Object { $_ })
}

function Start-AcaJobExecution {
	<#
	.SYNOPSIS
		Start the producer job and return the execution name, reconciling a
		transient CLI fault against the execution list instead of retrying it.
	.DESCRIPTION
		`job start` is not idempotent: a blind retry after a hidden success
		runs a second producer against the same cluster. On a transient fault
		(or an unparseable success) this polls the execution list for a name
		that was not there before the start. Exactly one new execution: it
		started; return it. More than one: ambiguous, throw. None within
		-ReconcileTimeoutSec: it did not start; re-issue, up to -MaxAttempts
		calls in total.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[ValidateRange(1, 3)][int] $MaxAttempts = 2,
		[int] $ReconcileTimeoutSec = 180,
		[int] $PollSec = 10
	)
	$before = Get-AcaJobExecutionNames -Context $Context
	if ($null -eq $before) {
		throw "Could not list $($Context.producerJob)'s executions before starting it, so a transient start fault could not be reconciled; refusing to start blind."
	}
	for ($attempt = 1; $attempt -le $MaxAttempts; $attempt++) {
		$out = Invoke-Az @(
			'containerapp', 'job', 'start',
			'--name', $Context.producerJob,
			'--resource-group', $Context.resourceGroup,
			'-o', 'json'
		) -AllowFailure
		$code = $LASTEXITCODE
		if ($code -eq 0) {
			$name = $null
			try { $name = [string](($out | ConvertFrom-Json).name) } catch { $name = $null }
			if ($name) { return $name }
			Write-Warning "[aca] job start succeeded but its output named no execution; reconciling against the execution list"
		} elseif (-not (Test-AzTransientFailure -Output @($out))) {
			throw "az containerapp job start --name $($Context.producerJob) failed (exit $code): $out"
		} else {
			Write-Warning "[aca] job start failed transiently (exit $code, attempt $attempt/$MaxAttempts); reconciling against the execution list instead of retrying"
		}

		$deadline = (Get-Date).AddSeconds($ReconcileTimeoutSec)
		while ($true) {
			$now = Get-AcaJobExecutionNames -Context $Context
			if ($null -ne $now) {
				$new = @($now | Where-Object { $_ -notin $before })
				if ($new.Count -eq 1) {
					Write-Host "[aca]   job start landed despite the fault: execution $($new[0])" -ForegroundColor DarkGray
					return $new[0]
				}
				if ($new.Count -gt 1) {
					throw "job start of $($Context.producerJob) is ambiguous after a transient fault: $($new.Count) new executions ($($new -join ', ')). Stop the extras before rerunning."
				}
			}
			if ((Get-Date) -ge $deadline) { break }
			Start-Sleep -Seconds $PollSec
		}
		if ($code -eq 0) {
			throw "job start of $($Context.producerJob) reported success but no new execution appeared within ${ReconcileTimeoutSec}s."
		}
		Write-Warning "[aca] job start provably did not land (no new execution within ${ReconcileTimeoutSec}s); re-issuing"
	}
	throw "job start of $($Context.producerJob) did not land after $MaxAttempts attempt(s), each failing transiently."
}

function Set-AcaSiloCount {
	<#
	.SYNOPSIS
		Pin the silo app to exactly N replicas, or park it at zero.
	.DESCRIPTION
		min = max with no scale rule, so the platform holds the count steady
		for the whole cohort instead of drifting under load - the silo count
		IS the independent variable of this experiment, so it must not move
		while a cohort is measured.

		N = 0 is the between-cohort resting state, and reaching a true zero
		takes a different verb. `--min-replicas 0` does NOT empty a rule-less
		app: ACA has nothing to scale on, so it holds one replica
		indefinitely. `--max-replicas 0` is rejected outright ("must be in the
		range [1,1000]"), and this CLI build has no `containerapp stop`. The
		mechanism that does work is deactivating the active revision, which
		reports runningState=Stopped with replicas=0 and bills nothing.

		Coming back up mints a fresh active revision. The app must be in
		Multiple revision mode first (Set-AcaSiloMultipleRevisionMode): in
		Single mode that update also reactivates the parked revision at its
		old replica count, against tables the cohort reset just deleted.

		Neither path returns until every superseded revision has retired
		(Wait-AcaRevisionsRetired). Deactivation and supersession both take
		30-60 s to drain the old revision's replicas, and the replica check
		only sees the latest revision, so without that gate the next cohort's
		warm-up overlapped its predecessor's tail (#3588).
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][ValidateRange(0, 30)][int] $Count,
		[string[]] $EnvVars = @(),
		[string[]] $PreserveEnvNames = @(
			'BENCH_CLUSTERING', 'BENCH_INGEST_MODE', 'BENCH_SHARD_COUNT',
			'BENCH_LEAF_STORAGE_KIND', 'BENCH_TOTAL_DURATION_SEC',
			'BENCH_WAL_EXTRA_ACCOUNT_URIS', 'BENCH_STORAGE_URI',
			'BENCH_CLUSTERING_TABLE_SERVICE_URI', 'AZURE_CLIENT_ID'
		),
		[int] $TimeoutSec = 600
	)

	if ($Count -eq 0) {
		Write-Host "[aca] parking $($Context.siloApp) at zero replicas" -ForegroundColor Cyan
		# Fail-closed listing. An empty result here is ambiguous: it means
		# either "already parked" or "the list call failed and we are about to
		# deactivate nothing". Those are opposite situations and the second one
		# silently leaves billable replicas running, which is exactly the
		# failure this function exists to prevent - observed once as a 300s
		# scale-to-zero timeout that left 2 replicas up with no explanation.
		# So distinguish them by asking the platform for the replica count,
		# and only treat an empty active-revision list as success when the app
		# genuinely has no replicas.
		$active = @(Get-AcaActiveSiloRevisionNames -Context $Context -Purpose 'parking')
		foreach ($rev in $active) {
			Write-Host "[aca]   deactivating revision $rev" -ForegroundColor DarkGray
			Invoke-AcaRevisionDeactivate -Context $Context -Revision $rev
		}
		if ($active.Count -eq 0) {
			Write-Host "[aca]   no active revisions to deactivate" -ForegroundColor DarkGray
		}
		# Wait for zero replicas. A drain has been observed to outlast 300 s
		# with the count still reading 1 (the next cohort's park then saw 0/0
		# at once), so a fixed deadline turned a slow drain into a failed
		# park. Wait-AcaSiloDrained re-deactivates any revision that turns
		# active while it waits - an update that landed behind a transient CLI
		# fault mints exactly such a late revision - and grants the drain
		# -DrainGraceSec more once every revision is confirmed inactive,
		# because then nothing is left to do but wait.
		Wait-AcaSiloDrained -Context $Context -TimeoutSec $TimeoutSec -DrainGraceSec $TimeoutSec
		# Wait-AcaSiloDrained lists replicas WITHOUT --revision, so it only
		# sees the latest revision. A deactivated revision keeps its replicas
		# draining for 30-60 s after that check passes, and those replicas
		# would overlap the next cohort's warm-up (#3588). Block until every
		# revision has actually retired before declaring the app parked.
		Wait-AcaRevisionsRetired -Context $Context -KeepRevision $null -TimeoutSec $TimeoutSec
		return
	}

	Write-Host "[aca] scaling $($Context.siloApp) to $Count replica(s)" -ForegroundColor Cyan
	Set-AcaSiloMultipleRevisionMode -Context $Context
	# ONE update, carrying both the env vars and the replica pinning.
	#
	# This must not be split into two `az containerapp update` calls. Every
	# update mints a NEW revision, and a second update supersedes the first
	# (the retirement below deactivates every revision but the newest), so
	# the replicas that had already
	# started, joined the clustering table and formed a cluster are torn down
	# and replaced. Observed directly - a cohort produced revisions
	# --0000004 (env) and --0000005 (scale) 2.5 minutes apart, so the cluster
	# the cohort waited for was destroyed immediately after it formed, and
	# the producer then measured whatever happened to be up.
	#
	# Combining them means exactly one revision per cohort, which is also
	# what makes the revision list a faithful audit log of the sweep.
	$updateArgs = @(
		'containerapp', 'update',
		'--name', $Context.siloApp,
		'--resource-group', $Context.resourceGroup
	)
	if ($EnvVars -and $EnvVars.Count -gt 0) {
		$updateArgs += '--set-env-vars'
		$updateArgs += $EnvVars

		# `--set-env-vars` MERGES into the app's existing env; it does not
		# replace it. So a knob that one cohort pinned and the next cohort
		# left at its default kept the earlier cohort's value. Nothing in the
		# log showed this, and it happened. A diagnostic
		# BENCH_WAL_PHASE2_COMMIT_TIMEOUT_SEC=0 and an A/B arm's
		# BENCH_WAL_BATCHED_SINGLE_ENTRY_APPENDS=0 both survived into later
		# cohorts, so arms labelled "shipping defaults" did not measure the
		# defaults. Remove every variable the new set does not name, except:
		# - secret-backed ones, which deploy-aca.ps1 owns;
		# - the deploy baseline in $PreserveEnvNames.
		# The removal rides the SAME update, so this still mints exactly one
		# revision per cohort.
		$stale = @(Get-AcaStaleSiloEnvNames -Context $Context -EnvVars $EnvVars -PreserveEnvNames $PreserveEnvNames)
		if ($stale.Count -gt 0) {
			Write-Host "[aca]   removing stale env from earlier cohorts: $($stale -join ', ')" -ForegroundColor DarkGray
			$updateArgs += '--remove-env-vars'
			$updateArgs += $stale
		}
	}
	$updateArgs += @('--min-replicas', "$Count", '--max-replicas', "$Count", '-o', 'none')
	# Not Invoke-Az -TransientRetries: the update is not idempotent (see
	# Invoke-AcaSiloUpdate, which reconciles a transient fault instead).
	Invoke-AcaSiloUpdate -Context $Context -UpdateArgs $updateArgs -Count $Count

	$replicas = Wait-AcaSiloReplicas -Context $Context -Expected $Count -TimeoutSec $TimeoutSec

	# Retire every superseded revision before handing the cluster to the
	# caller.
	#
	# Single revision mode deactivated the previous revision on its own, but
	# it did so LAZILY: the old replicas kept running while they drained, and
	# ACA gives no completion signal. Every cohort so far logged "2 active
	# revisions" at this point, which means the measurement window could open
	# with up to 2N silos alive instead of N - all of them pointed at the one
	# shared Azure Storage account.
	#
	# That is not merely untidy, it is a measurement and reliability defect.
	# It caused an intermittent hard failure: with double the silos competing
	# for the per-silo WAL replay permit queue, the incoming cohort's warm-up
	# was refused admission ("the per-silo WAL replay permit queue already
	# holds 17 admitted waiter(s) ... the smoothed queue wait is 23527 ms")
	# and the producer aborted after exhausting its 12 retries. It presented
	# as flakiness because it depends purely on how fast the previous
	# revision happened to drain.
	#
	# So make the hand-over explicit and synchronous: deactivate every
	# revision except the newest, then wait for the replica count to settle
	# back to exactly $Count. Deactivation is best-effort per revision (one
	# already-deactivating revision must not abort a sweep), but the
	# subsequent wait is authoritative.
	#
	# "Newest" is decided by properties.createdTime, NOT by sorting the
	# revision names. A revision name is `<app>--<suffix>`, and ACA mints
	# the suffix two different ways in the same app: a zero-padded ordinal
	# (`--0000001`) when it names the revision itself, and a random string
	# (`--aux0gii`) otherwise. Those do not share an ordering, so an
	# alphabetical sort is not a recency order and can rank an older
	# revision last. That is not hypothetical - it stalled a sweep here:
	# `--aux0gii` (19:56:38) sorted above the newer `--0000001` (19:57:18),
	# so the live revision was retired and the stale one kept, the app was
	# left with zero active revisions, and the wait below polled for a
	# replica count that could never arrive.
	#
	# The listing is fail-closed (#3588). It used to warn and carry on when
	# the list call failed, which is exactly the case where a superseded
	# revision could still be draining into the measured window unobserved.
	$activeTsv = $null
	$listOk = $false
	for ($attempt = 1; $attempt -le 3 -and -not $listOk; $attempt++) {
		$activeTsv = Invoke-Az @(
			'containerapp', 'revision', 'list',
			'--name', $Context.siloApp,
			'--resource-group', $Context.resourceGroup,
			'--all',
			'--query', "[?properties.active].[name,properties.createdTime]",
			'-o', 'tsv'
		) -AllowFailure
		if ($LASTEXITCODE -eq 0 -and $activeTsv) {
			$listOk = $true
		} else {
			Write-Warning "[aca] active revision list failed or was empty (attempt $attempt/3) after scaling $($Context.siloApp); retrying"
			Start-Sleep -Seconds 5
		}
	}
	if (-not $listOk) {
		throw "Could not enumerate the active revisions of $($Context.siloApp) after scaling it to $Count. A superseded revision may still be draining into this cohort, so the cohort cannot be measured; check: az containerapp revision list -n $($Context.siloApp) -g $($Context.resourceGroup) --all"
	}
	$active = @(($activeTsv -split "`r?`n") |
		ForEach-Object { $_.Trim() } |
		Where-Object { $_ } |
		ForEach-Object {
			$parts = $_ -split "`t"
			$created = [datetime]::MinValue
			if ($parts.Count -gt 1) { [void][datetime]::TryParse($parts[1], [ref]$created) }
			[pscustomobject]@{ Name = $parts[0].Trim(); Created = $created }
		} |
		Sort-Object Created)
	$keep = $active[-1].Name
	if ($active.Count -gt 1) {
		foreach ($rev in $active) {
			if ($rev.Name -eq $keep) { continue }
			Write-Host "[aca]   retiring superseded revision $($rev.Name)" -ForegroundColor DarkGray
			Invoke-Az @(
				'containerapp', 'revision', 'deactivate',
				'--name', $Context.siloApp,
				'--resource-group', $Context.resourceGroup,
				'--revision', $rev.Name,
				'-o', 'none'
			) -AllowFailure | Out-Null
		}
		$replicas = Wait-AcaSiloReplicas -Context $Context -Expected $Count -TimeoutSec $TimeoutSec
	}

	# Deactivation is not retirement (#3588). A revision that Single revision
	# mode, or the loop above, has deactivated reports active=false at once,
	# but its replicas keep running while they drain, and the replica-count
	# wait above cannot see them: `replica list` without --revision only
	# lists the latest revision. Every adjacent pair of cohort revisions was
	# observed overlapping in ContainerAppSystemLogs_CL, so the incoming
	# cohort warmed up sharing the storage account and the WAL replay permit
	# queue with a still-draining predecessor. Hand over only once every
	# revision except the one this cohort runs on has genuinely retired.
	Wait-AcaRevisionsRetired -Context $Context -KeepRevision $keep -TimeoutSec $TimeoutSec

	return $replicas
}

function Set-AcaSiloMultipleRevisionMode {
	<#
	.SYNOPSIS
		Put the silo app in Multiple revision mode before a cohort update.
	.DESCRIPTION
		In Single revision mode, an `az containerapp update` on an app whose
		revisions were all deactivated by a park briefly REACTIVATES the last
		parked revision, at its old replica count, alongside the new one.
		Proven on a parked rig: the update brought back the previous revision
		with 2 replicas for 30-40 s. Those silos restart with the previous
		cohort's WAL and grain-state table names, which Reset-AcaBenchTables
		has just deleted, so they log TableBeingDeleted and exit 139 while the
		new cohort warms up. In Multiple revision mode the same update creates
		only the new revision and parked revisions stay Stopped.

		The silo app has no ingress, so the traffic split that Multiple mode
		adds is irrelevant; Set-AcaSiloCount retires superseded revisions
		explicitly. Changing the mode mints no revision. Fail-closed: a rig
		that cannot be confirmed in Multiple mode is not measured.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context
	)

	$query = @(
		'containerapp', 'show',
		'--name', $Context.siloApp,
		'--resource-group', $Context.resourceGroup,
		'--query', 'properties.configuration.activeRevisionsMode',
		'-o', 'tsv'
	)
	$mode = "$(Invoke-Az $query -AllowFailure -TransientRetries 3)".Trim()
	if ($mode -ieq 'Multiple') { return }

	Write-Host "[aca]   switching $($Context.siloApp) from '$mode' to Multiple revision mode (a Single-mode update reactivates the parked revision)" -ForegroundColor DarkGray
	Invoke-Az @(
		'containerapp', 'revision', 'set-mode',
		'--name', $Context.siloApp,
		'--resource-group', $Context.resourceGroup,
		'--mode', 'multiple',
		'-o', 'none'
	) -TransientRetries 3 | Out-Null
	$mode = "$(Invoke-Az $query -AllowFailure -TransientRetries 3)".Trim()
	if ($mode -ine 'Multiple') {
		throw "Could not put $($Context.siloApp) in Multiple revision mode (reads '$mode'). A Single-mode update would reactivate the parked revision against deleted tables, so the cohort is not run."
	}
}

function Reset-AcaBenchTables {
	<#
	.SYNOPSIS
		Delete every table in the rig's storage account except the ones named
		in -Keep, so the next cohort starts against empty storage.
	.DESCRIPTION
		Each cohort mints a fresh tree, but that tree used to land in the same
		WAL and grain-state tables as every tree before it. The old trees
		never go away: their registry entries and grain state stay in the
		shared grain-state table, so every new cluster enumerates them and
		runs background work against them (WAL GC floor retries, the storage
		usage fan-out) during the measured window. With about 17-19 such trees
		accumulated, that work correlated with the multi-second stalls
		tracked in #3458, and the effect grew from cohort to cohort.

		Deletion runs through the ARM management plane
		(Microsoft.Storage/.../tableServices/default/tables), so the operator
		needs no data-plane role on the account. It MUST only run while the
		silos are parked: deleting a table under a live silo produces
		arbitrary faults rather than a clean slate. The caller guarantees that.

		Azure Tables refuses to recreate a just-deleted name for a while
		(TableBeingDeleted), so the caller is expected to point the next
		cohort at fresh table names rather than the ones deleted here.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[string[]] $Keep = @('OrleansSiloInstances'),
		# Defaults to the rig's primary account. The extra WAL accounts are
		# reset by passing each one with -Keep @(): they hold no clustering table.
		[string] $StorageAccount
	)
	if (-not $StorageAccount) { $StorageAccount = [string]$Context.storage }
	$sub = (Invoke-Az @('account', 'show', '--query', 'id', '-o', 'tsv')).Trim()
	$base = "https://management.azure.com/subscriptions/$sub/resourceGroups/$($Context.resourceGroup)/providers/Microsoft.Storage/storageAccounts/$StorageAccount/tableServices/default/tables"
	$api = 'api-version=2023-05-01'
	$listJson = Invoke-Az @('rest', '--method', 'get', '--url', "${base}?$api", '-o', 'json')
	$names = @(($listJson | ConvertFrom-Json).value | ForEach-Object { [string]$_.name })
	$doomed = @($names | Where-Object { $_ -notin $Keep })
	foreach ($n in $doomed) {
		Invoke-Az @('rest', '--method', 'delete', '--url', "$base/${n}?$api", '-o', 'none') | Out-Null
	}
	Write-Host "[aca] storage reset ($StorageAccount): deleted $($doomed.Count) table(s), kept $(@($names | Where-Object { $_ -in $Keep }).Count)" -ForegroundColor DarkGray
	return $doomed
}

function Get-AcaStorageMetricsLine {
	<#
	.SYNOPSIS
		Read one storage account's Azure Monitor metrics for a cohort window
		and return its '[storage-metrics]' cohort-log line.
	.DESCRIPTION
		Queries the account's table service at one-minute grain: Transactions
		split by ResponseType (throttling shows up as ServerBusyError /
		ClientThrottlingError), and SuccessServerLatency versus
		SuccessE2ELatency (the gap is time outside the storage service:
		network and client-side queueing). The window is widened to whole
		minutes, so it covers the cohort's warm-up and drain as well as the
		measurement; every cohort runs alone on its rig's accounts, so nothing
		else contributes to it.

		Metrics land a few minutes after the fact. The query is retried while
		the account reports no transactions at all - a cohort always makes
		some - up to -MaxWaitSec, and an account still empty after that is
		reported 'unavailable' rather than as idle. Never throws: storage
		metrics are context for the cell, not part of its grade.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][string] $StorageAccount,
		[Parameter(Mandatory)][string] $Role,
		[Parameter(Mandatory)][datetime] $SinceUtc,
		[Parameter(Mandatory)][datetime] $UntilUtc,
		[int] $MaxWaitSec = 300
	)
	try {
		$sub = (Invoke-Az @('account', 'show', '--query', 'id', '-o', 'tsv')).Trim()
		$resource = "/subscriptions/$sub/resourceGroups/$($Context.resourceGroup)/providers/Microsoft.Storage/storageAccounts/$StorageAccount/tableServices/default"
		$start = [datetime]::new($SinceUtc.Ticks - ($SinceUtc.Ticks % [TimeSpan]::TicksPerMinute), [DateTimeKind]::Utc)
		$end = [datetime]::new($UntilUtc.Ticks - ($UntilUtc.Ticks % [TimeSpan]::TicksPerMinute), [DateTimeKind]::Utc).AddMinutes(2)
		$window = @('--start-time', $start.ToString('yyyy-MM-ddTHH:mm:ssZ'), '--end-time', $end.ToString('yyyy-MM-ddTHH:mm:ssZ'), '--interval', 'PT1M')
		$deadline = (Get-Date).AddSeconds($MaxWaitSec)
		while ($true) {
			$txJson = Invoke-Az (@('monitor', 'metrics', 'list', '--resource', $resource,
				'--metrics', 'Transactions', '--aggregation', 'Total', '--filter', "ResponseType eq '*'") + $window + @('-o', 'json'))
			$latJson = Invoke-Az (@('monitor', 'metrics', 'list', '--resource', $resource,
				'--metrics', 'SuccessServerLatency', 'SuccessE2ELatency', '--aggregation', 'Average', 'Maximum') + $window + @('-o', 'json'))
			$metrics = ConvertFrom-StorageMetricsResponse -TransactionsJson $txJson -LatencyJson $latJson
			if ($metrics.Transactions -gt 0) {
				return Format-StorageMetricsLine -Account $StorageAccount -Role $Role -Metrics $metrics
			}
			if ((Get-Date) -ge $deadline) {
				return Format-StorageMetricsLine -Account $StorageAccount -Role $Role -Unavailable 'no-transactions-reported'
			}
			Write-Host "[aca]   waiting for storage metrics of $StorageAccount" -ForegroundColor DarkGray
			Start-Sleep -Seconds 30
		}
	} catch {
		Write-Warning "[aca] storage metrics for $StorageAccount unavailable: $($_.Exception.Message)"
		return Format-StorageMetricsLine -Account $StorageAccount -Role $Role -Unavailable 'query-failed'
	}
}

function Get-AcaSiloResourceMetricsLine {
	<#
	.SYNOPSIS
		Read the silo app's per-replica CPU and memory for a cohort window and
		return its '[silo-resources]' cohort-log line.
	.DESCRIPTION
		Queries UsageNanoCores and WorkingSetBytes (Maximum, one-minute grain)
		filtered to the cohort's silo revision and split by pod, and keeps the
		busiest pod per minute (_silo-resources.ps1). Metrics land a few
		minutes late, so the query is retried until the series reaches the
		window's last minutes, up to -MaxWaitSec; whatever has landed by then
		is reported, and an empty series reads 'unavailable'. Never throws:
		resource figures are context, not part of the grade.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][string] $RevisionName,
		[Parameter(Mandatory)][datetime] $SinceUtc,
		[Parameter(Mandatory)][datetime] $UntilUtc,
		[int] $MaxWaitSec = 300
	)
	try {
		$sub = (Invoke-Az @('account', 'show', '--query', 'id', '-o', 'tsv')).Trim()
		$resource = "/subscriptions/$sub/resourceGroups/$($Context.resourceGroup)/providers/Microsoft.App/containerApps/$($Context.siloApp)"
		$start = [datetime]::new($SinceUtc.Ticks - ($SinceUtc.Ticks % [TimeSpan]::TicksPerMinute), [DateTimeKind]::Utc)
		$end = [datetime]::new($UntilUtc.Ticks - ($UntilUtc.Ticks % [TimeSpan]::TicksPerMinute), [DateTimeKind]::Utc).AddMinutes(2)
		$wantMinute = $end.AddMinutes(-4).ToString('yyyy-MM-ddTHH:mm', [System.Globalization.CultureInfo]::InvariantCulture)
		$cpuLimit = if ($Context.Contains('siloCpu') -and $Context.siloCpu) { [double]$Context.siloCpu } else { 0.0 }
		$memLimit = if ($Context.Contains('siloMemoryGi') -and $Context.siloMemoryGi) { [double]$Context.siloMemoryGi * 1GB } else { 0.0 }
		$deadline = (Get-Date).AddSeconds($MaxWaitSec)
		while ($true) {
			$json = Invoke-Az -TransientRetries 2 (@('monitor', 'metrics', 'list', '--resource', $resource,
				'--metrics', 'UsageNanoCores', 'WorkingSetBytes', '--aggregation', 'Maximum', '--interval', 'PT1M',
				'--filter', "revisionName eq '$RevisionName' and podName eq '*'",
				'--start-time', $start.ToString('yyyy-MM-ddTHH:mm:ssZ'), '--end-time', $end.ToString('yyyy-MM-ddTHH:mm:ssZ'), '-o', 'json')) |
				ForEach-Object { [string]$_ }
			$json = @($json) -join "`n"
			$metrics = ConvertFrom-SiloResourceMetricsResponse -Json $json
			$last = if ($metrics.Cpu.Count -gt 0) { @($metrics.Cpu.Keys)[-1] } else { $null }
			$complete = ($null -ne $last) -and ([string]::CompareOrdinal($last, $wantMinute) -ge 0)
			if ($complete -or (Get-Date) -ge $deadline) {
				if ($metrics.Cpu.Count -eq 0 -and $metrics.Mem.Count -eq 0) {
					return Format-SiloResourcesLine -Unavailable 'no-points-reported'
				}
				return Format-SiloResourcesLine -Metrics $metrics -CpuLimitCores $cpuLimit -MemLimitBytes $memLimit
			}
			Write-Host "[aca]   waiting for silo resource metrics of $RevisionName" -ForegroundColor DarkGray
			Start-Sleep -Seconds 30
		}
	} catch {
		Write-Warning "[aca] silo resource metrics for $RevisionName unavailable: $($_.Exception.Message)"
		return Format-SiloResourcesLine -Unavailable 'query-failed'
	}
}

function Get-AcaActiveSiloRevision {
	<#
	.SYNOPSIS
		Return the name of the silo app's newest active revision.
	.DESCRIPTION
		Because Set-AcaSiloCount issues exactly one `az containerapp update`
		per cohort and retires every superseded revision before it returns,
		the active revision is a one-to-one label for the cohort's silos. That
		makes it the strongest available filter for the silo log harvest:
		superseded revisions from earlier cohorts remain in Log Analytics
		indefinitely and emit the same line shapes, and neither a time window
		nor an app name can separate them. A revision name can.

		"Newest" is decided by properties.createdTime, never by sorting
		revision names: ACA mints both ordinal (`--0000001`) and random
		(`--aux0gii`) suffixes in one app, so a name sort is not a recency
		order (see Set-AcaSiloCount, where that once retired the live
		revision).

		Returns $null if no revision is active (the parked state) or the
		listing fails; a caller about to measure must treat that as fatal.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context
	)
	$json = Invoke-Az @(
		'containerapp', 'revision', 'list',
		'--name', $Context.siloApp,
		'--resource-group', $Context.resourceGroup,
		'--query', "[?properties.active].{name:name,created:properties.createdTime}",
		'-o', 'json'
	) -AllowFailure -TransientRetries 3
	if ($LASTEXITCODE -ne 0 -or -not $json -or -not $json.Trim()) { return $null }
	try { $rows = @($json | ConvertFrom-Json) } catch { return $null }
	$active = @($rows | Where-Object { $_ -and $_.name } | ForEach-Object {
		$created = [datetime]::MinValue
		if ($_.created) { [void][datetime]::TryParse([string]$_.created, [ref]$created) }
		[pscustomobject]@{ Name = [string]$_.name; Created = $created }
	} | Sort-Object Created)
	if ($active.Count -eq 0) { return $null }
	if ($active.Count -gt 1) {
		# Set-AcaSiloCount retires superseded revisions before returning, so
		# this should not happen. If it does the cohort's silo set is
		# ambiguous, so say so rather than silently harvesting one revision.
		Write-Warning "[aca] $($Context.siloApp) has $($active.Count) active revisions ($($active.Name -join ', ')); expected exactly 1. Harvesting the newest by createdTime."
	}
	return $active[-1].Name
}

function Wait-AcaSiloReplicas {
	<#
	.SYNOPSIS
		Block until the silo app reports exactly the expected running replica
		count, and return their pod IPs.
	.DESCRIPTION
		Starting the producer before every silo has joined the cluster would
		measure a partially-formed cluster and attribute the shortfall to the
		topology, which is precisely the variable under test. Waiting for the
		platform's replica list is necessary but not sufficient - the caller
		additionally waits for cluster membership - so this is the first of
		two gates, not the only one.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][int] $Expected,
		[int] $TimeoutSec = 600
	)
	$deadline = (Get-Date).AddSeconds($TimeoutSec)
	$lastSeen = -1
	while ((Get-Date) -lt $deadline) {
		$json = Invoke-Az @(
			'containerapp', 'replica', 'list',
			'--name', $Context.siloApp,
			'--resource-group', $Context.resourceGroup,
			'-o', 'json'
		) -AllowFailure
		$running = @()
		if ($LASTEXITCODE -eq 0 -and $json -and $json.Trim()) {
			try {
				$replicas = $json | ConvertFrom-Json
				$running = @($replicas | Where-Object { $_.properties.runningState -eq 'Running' })
			} catch { $running = @() }
		}
		if ($running.Count -ne $lastSeen) {
			Write-Host "[aca]   replicas running: $($running.Count)/$Expected" -ForegroundColor DarkGray
			$lastSeen = $running.Count
		}
		if ($running.Count -eq $Expected) { return @($running | ForEach-Object { $_.name }) }
		Start-Sleep -Seconds 5
	}
	throw "Timed out after ${TimeoutSec}s waiting for $($Context.siloApp) to report $Expected running replica(s) (last saw $lastSeen)."
}

function Get-AcaLingeringRevisions {
	<#
	.SYNOPSIS
		Return the names of revisions, other than -KeepRevision, that have
		not yet retired.
	.DESCRIPTION
		A pure function over the objects `az containerapp revision list --all
		-o json` returns, so the retirement verdict can be exercised without
		Azure. A revision counts as lingering when any of these hold:

		- it is still active;
		- it reports a replica count above zero;
		- its runningState is anything other than a terminal state (Stopped,
		  Failed, Deprovisioned) or absent;
		- -ReplicaCounts maps its name to a non-zero value. The caller fills
		  that map from `replica list --revision <name>`, which is the
		  authoritative per-revision view; a negative value records a probe
		  that failed, and an unproven revision is not a retired one.

		Deactivation alone is not retirement: a deactivated revision reports
		active=false immediately while its replicas are still draining
		(#3588), which is why the first rule is not sufficient on its own.
	#>
	[CmdletBinding()] param(
		[AllowEmptyCollection()][object[]] $Revisions = @(),
		[AllowNull()][string] $KeepRevision,
		[System.Collections.IDictionary] $ReplicaCounts = @{}
	)
	$terminal = @('Stopped', 'Failed', 'Deprovisioned')
	$lingering = [System.Collections.Generic.List[string]]::new()
	foreach ($rev in @($Revisions)) {
		if ($null -eq $rev -or -not $rev.PSObject.Properties['name']) { continue }
		$name = [string]$rev.name
		if (-not $name -or $name -eq $KeepRevision) { continue }
		$props = if ($rev.PSObject.Properties['properties']) { $rev.properties } else { $null }
		$active = $false
		$replicaCount = 0
		$state = ''
		if ($null -ne $props) {
			if ($props.PSObject.Properties['active']) { $active = [bool]$props.active }
			if ($props.PSObject.Properties['replicas'] -and $null -ne $props.replicas) { $replicaCount = [int]$props.replicas }
			if ($props.PSObject.Properties['runningState'] -and $null -ne $props.runningState) { $state = [string]$props.runningState }
		}
		$probed = 0
		if ($ReplicaCounts.Contains($name)) { $probed = [int]$ReplicaCounts[$name] }
		$stateLive = $state -and ($terminal -notcontains $state)
		if ($active -or $replicaCount -gt 0 -or $stateLive -or $probed -ne 0) {
			$lingering.Add($name)
		}
	}
	return , $lingering.ToArray()
}

function Wait-AcaRevisionsRetired {
	<#
	.SYNOPSIS
		Block until every silo revision except -KeepRevision has retired.
	.DESCRIPTION
		Wait-AcaSiloReplicas lists replicas without --revision, so it only
		sees the latest revision. When a cohort transition supersedes or
		deactivates a revision, that revision's replicas keep running for
		30-60 s while they drain, invisible to that check. Every adjacent pair
		of cohort revisions was observed overlapping in
		ContainerAppSystemLogs_CL (#3588): the incoming cohort warmed up
		sharing the storage account and the WAL replay permit queue with its
		predecessor, so its warm-up was not independent of the previous
		cohort's tail.

		This is the gate that closes that window. Each poll lists every
		revision, classifies it with Get-AcaLingeringRevisions, and also asks
		`replica list --revision` about the -ProbeRecent most recently created
		superseded revisions - the only ones that can still be draining -
		rather than trusting revision-level fields alone. It is fail-closed: a
		listing or probe that fails counts as not yet retired, and the wait
		throws on timeout naming the revisions still holding replicas, rather
		than letting a cohort be measured on top of them.

		Pass -KeepRevision $null when parking, where every revision must go.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[AllowNull()][string] $KeepRevision,
		[int] $TimeoutSec = 600,
		[int] $ProbeRecent = 2
	)
	$deadline = (Get-Date).AddSeconds($TimeoutSec)
	$lastReport = $null
	$lingering = @('<revision list not yet read>')
	while ((Get-Date) -lt $deadline) {
		$json = Invoke-Az @(
			'containerapp', 'revision', 'list',
			'--name', $Context.siloApp,
			'--resource-group', $Context.resourceGroup,
			'--all',
			'-o', 'json'
		) -AllowFailure
		$revisions = $null
		if ($LASTEXITCODE -eq 0 -and $json -and $json.Trim()) {
			try { $revisions = @($json | ConvertFrom-Json) } catch { $revisions = $null }
		}
		if ($null -eq $revisions) {
			$lingering = @('<revision list failed>')
		} else {
			$counts = @{}
			$recent = @($revisions |
				Where-Object { $_ -and $_.PSObject.Properties['name'] -and $_.name -ne $KeepRevision } |
				Sort-Object -Descending -Property {
					$created = [datetime]::MinValue
					if ($_.PSObject.Properties['properties'] -and $_.properties.PSObject.Properties['createdTime']) {
						[void][datetime]::TryParse([string]$_.properties.createdTime, [ref]$created)
					}
					$created
				} |
				Select-Object -First $ProbeRecent)
			foreach ($rev in $recent) {
				$replicaJson = Invoke-Az @(
					'containerapp', 'replica', 'list',
					'--name', $Context.siloApp,
					'--resource-group', $Context.resourceGroup,
					'--revision', $rev.name,
					'-o', 'json'
				) -AllowFailure
				$n = -1
				if ($LASTEXITCODE -eq 0) {
					if (-not $replicaJson -or -not $replicaJson.Trim()) {
						$n = 0
					} else {
						try { $n = @($replicaJson | ConvertFrom-Json | Where-Object { $_ }).Count } catch { $n = -1 }
					}
				}
				$counts[[string]$rev.name] = $n
			}
			$lingering = Get-AcaLingeringRevisions -Revisions $revisions -KeepRevision $KeepRevision -ReplicaCounts $counts
		}
		$report = ($lingering | Sort-Object) -join ', '
		if ($report -ne $lastReport) {
			if ($lingering.Count -gt 0) {
				Write-Host "[aca]   waiting for superseded revision(s) to retire: $report" -ForegroundColor DarkGray
			}
			$lastReport = $report
		}
		if ($lingering.Count -eq 0) {
			Write-Host "[aca]   no superseded revision holds replicas" -ForegroundColor DarkGray
			return
		}
		Start-Sleep -Seconds 5
	}
	throw "Timed out after ${TimeoutSec}s waiting for superseded revision(s) of $($Context.siloApp) to retire: $(($lingering | Sort-Object) -join ', '). Their replicas would overlap the next cohort's warm-up; check: az containerapp revision list -n $($Context.siloApp) -g $($Context.resourceGroup) --all"
}

function Wait-AcaJobExecution {
	<#
	.SYNOPSIS
		Block until a job execution leaves its running state; return that state.
	.DESCRIPTION
		Returns rather than throws on Failed. A failed producer is a real
		measurement outcome the caller needs to record against the cell and
		carry on from, not a reason to abandon a sweep that may have hours of
		completed cells behind it.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][string] $ExecutionName,
		[int] $TimeoutSec = 1800
	)
	$deadline = (Get-Date).AddSeconds($TimeoutSec)
	$last = ''
	while ((Get-Date) -lt $deadline) {
		$json = Invoke-Az @(
			'containerapp', 'job', 'execution', 'show',
			'--name', $Context.producerJob,
			'--resource-group', $Context.resourceGroup,
			'--job-execution-name', $ExecutionName,
			'-o', 'json'
		) -AllowFailure
		if ($LASTEXITCODE -eq 0 -and $json -and $json.Trim()) {
			try {
				$state = ($json | ConvertFrom-Json).properties.status
				if ($state -and $state -ne $last) {
					Write-Host "[aca]   job execution: $state" -ForegroundColor DarkGray
					$last = $state
				}
				if ($state -in @('Succeeded', 'Failed', 'Stopped', 'Degraded')) { return $state }
			} catch { }
		}
		Start-Sleep -Seconds 10
	}
	Write-Warning "[aca] job execution $ExecutionName still running after ${TimeoutSec}s; stopping it"
	Invoke-Az @(
		'containerapp', 'job', 'stop',
		'--name', $Context.producerJob, '--resource-group', $Context.resourceGroup,
		'--job-execution-name', $ExecutionName, '-o', 'none'
	) -AllowFailure | Out-Null
	return 'TimedOut'
}

function Get-AcaJobLog {
	<#
	.SYNOPSIS
		Harvest a job execution's stdout from Log Analytics, in order.
	.DESCRIPTION
		Retries until the producer's terminal "[producer] DONE" marker is
		present or the wait budget is exhausted, because workspace ingestion
		lags the run by a minute or two and a query issued the instant the job
		finishes reliably returns a truncated log. Truncation here is
		especially dangerous: the harness parses per-second lines, so a short
		log does not look broken, it looks like a slower cohort. Waiting for
		the marker is what distinguishes "the run ended" from "the log has
		caught up with the run".

		Falls back to whatever the workspace has if the marker never arrives -
		a producer that crashed never printed one, and its partial log is the
		evidence for why the cell failed.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][string] $ExecutionName,
		[Parameter(Mandatory)][datetime] $SinceUtc,
		[Parameter(Mandatory)][string] $TreeId,
		[int] $MaxWaitSec = 420
	)
	# Anchor every decision to THIS cohort's tree id.
	#
	# Neither the time filter nor the execution filter is sufficient on its
	# own. A previous cohort's container can still be draining inside the
	# window, and a superseded silo revision running in `tcp` ingest mode
	# emits the very same `[producer] ...` / `[silo] t=` line shapes from its
	# own standalone benchmark. Both were observed: a harvest returned a
	# complete PREVIOUS run, terminated on that run's `[producer] DONE`, and
	# handed back a log whose first 9,500 lines belonged to a different
	# experiment - while looking perfectly well-formed.
	#
	# The tree id is minted per cohort and appears in the producer's
	# `settings treeId=...` banner, so slicing from the LAST occurrence of
	# that banner is a positive identification of this cohort's output. It
	# cannot be satisfied by a stale line, because a stale line carries a
	# different tree id.
	$anchor = "settings treeId=$TreeId"
	$doneMarker = '[producer] DONE'
	$sliceToCohort = {
		param($all)
		$idx = -1
		for ($i = 0; $i -lt $all.Count; $i++) {
			if ($all[$i] -and $all[$i].Contains($anchor)) { $idx = $i }
		}
		if ($idx -lt 0) { return @() }
		return @($all[$idx..($all.Count - 1)])
	}
	# SINGLE LINE, deliberately. `az` on Windows resolves to az.cmd, a batch
	# file, and cmd.exe truncates an argument at the first embedded newline.
	# A multi-line here-string query therefore reaches the service as just
	# "ContainerAppConsoleLogs_CL" - a bare table scan with EVERY `| where`
	# clause silently discarded. That failure is invisible: the query
	# succeeds, returns plenty of rows, and the harness happily parses a
	# blend of several different experiments' logs. KQL uses `|` as its
	# operator separator, so one line is fully equivalent and immune.
	#
	# Identify the execution by ContainerGroupName_s ONLY. There is no
	# ExecutionName_s column on this table: a job execution's replica pod
	# surfaces as ContainerGroupName_s = '<execution>-<podsuffix>' (e.g.
	# 'prod-l3dev01-72uclpq-qmnh5'), with ContainerJobName_s carrying the
	# bare job name. Referencing a column that does not exist makes the
	# WHOLE query fail with a SEM0100 semantic error - see the fail-fast
	# guard below for why that mattered so much.
	$kql = "ContainerAppConsoleLogs_CL | where TimeGenerated >= datetime($($SinceUtc.ToString('o'))) | where ContainerGroupName_s startswith '$ExecutionName' | project TimeGenerated, Log_s | order by TimeGenerated asc | limit 100000"
	$deadline = (Get-Date).AddSeconds($MaxWaitSec)
	$best = @()
	$everSucceeded = $false
	while ($true) {
		$json = Invoke-Az @(
			'monitor', 'log-analytics', 'query',
			'--workspace', $Context.workspaceId,
			'--analytics-query', $kql,
			'-o', 'json'
		) -AllowFailure -TransientRetries 2
		# FAIL FAST on a query that never once succeeded. A malformed KQL
		# (a mistyped or non-existent column) returns a semantic error on
		# EVERY poll, and -AllowFailure turns that into an empty result -
		# which is byte-identical to "the logs have not been ingested yet".
		# The harvest then polls to its deadline printing a reassuring
		# "waiting for log ingestion (0 line(s))" while the query could
		# never have worked. That is the same failure shape as the az.cmd
		# truncation above: a broken query presenting as normal operation.
		# Ingestion lag is real, so a transient miss must be tolerated - but
		# a query that has not succeeded ONCE is a bug, not lag, and saying
		# so immediately costs minutes instead of the full MaxWaitSec.
		if ($LASTEXITCODE -ne 0 -and -not $everSucceeded) {
			throw "[aca] Log Analytics query failed on its first attempt and has never succeeded. This is a malformed query, not ingestion lag. Query: $kql"
		}
		if ($LASTEXITCODE -eq 0 -and $json -and $json.Trim()) {
			$everSucceeded = $true
			try {
				$rows = @($json | ConvertFrom-Json)
				# @() because an empty slice, returned through `&`, arrives as
				# $null, whose .Count throws under strict mode.
				$cohort = @(& $sliceToCohort @($rows | ForEach-Object { $_.Log_s }))
				if ($cohort.Count -gt $best.Count) { $best = $cohort }
				# NOT -like. PowerShell wildcards treat [...] as a character
				# class, so '*[producer] DONE*' asks for one character from
				# {p,r,o,d,u,c,e} followed by " DONE". The real line has ']'
				# in that position, so the pattern can never match and the
				# harvest loops until its deadline with every line already
				# in hand. Ordinal Contains has no metacharacters.
				#
				# The search runs over the tree-id-anchored slice, so a
				# previous cohort's DONE can never end this one early.
				if ($cohort | Where-Object { $_ -and $_.Contains($doneMarker) }) { return $cohort }
			} catch {
				# Keep polling (a response can be cut short mid-ingestion), but
				# never silently: a parse failure on every poll would otherwise
				# present as "waiting for log ingestion" until the deadline.
				Write-Warning "[aca] log harvest for $ExecutionName could not parse the query response ($($_.Exception.Message)); retrying"
			}
		}
		if ((Get-Date) -ge $deadline) {
			Write-Warning "[aca] log harvest for $ExecutionName (tree $TreeId) did not observe a terminal marker within ${MaxWaitSec}s; returning $($best.Count) line(s)"
			return $best
		}
		Write-Host "[aca]   waiting for log ingestion ($($best.Count) line(s) for tree $TreeId so far)" -ForegroundColor DarkGray
		Start-Sleep -Seconds 20
	}
}

function ConvertTo-AcaUtcDateTime {
	<#
	.SYNOPSIS
		Normalise a Log Analytics timestamp (a DateTime from ConvertFrom-Json,
		or an ISO-8601 string) to a UTC DateTime.
	#>
	[CmdletBinding()] param([Parameter(Mandatory)][AllowNull()][object] $Value)
	if ($Value -is [datetime]) {
		if ($Value.Kind -eq [DateTimeKind]::Local) { return $Value.ToUniversalTime() }
		if ($Value.Kind -eq [DateTimeKind]::Unspecified) { return [datetime]::SpecifyKind($Value, [DateTimeKind]::Utc) }
		return $Value
	}
	return [DateTimeOffset]::Parse([string]$Value, [System.Globalization.CultureInfo]::InvariantCulture).UtcDateTime
}

function Get-AcaSiloLogSlicePlan {
	<#
	.SYNOPSIS
		Split a silo-log harvest into per-replica time slices, each small
		enough to fetch in one Log Analytics query.
	.DESCRIPTION
		Pure: takes the planner's per-replica, per-minute counts and returns
		the slices, so it is tested without Azure. Each replica's minutes are
		packed, in time order, into contiguous slices of at most -MaxRows rows
		and -MaxBytes bytes of log text. Boundaries fall on whole minutes, so
		the census reduction's one-minute bins never straddle two slices. A
		replica's first slice starts at the window start and its last ends at
		the window end (inclusive), so together the slices cover the whole
		window and a row cannot fall between two of them. A single minute
		over either bound becomes a slice of its own, which the fetch pages.
	.OUTPUTS
		Objects with Replica, StartUtc, EndUtc, EndInclusive, Rows, Bytes,
		ordered by replica (ordinal) then start.
	#>
	[CmdletBinding()] param(
		[AllowEmptyCollection()][object[]] $Counts,
		[Parameter(Mandatory)][datetime] $SinceUtc,
		[Parameter(Mandatory)][datetime] $UntilUtc,
		[ValidateRange(1, 500000)][long] $MaxRows = 50000,
		[ValidateRange(1, [long]::MaxValue)][long] $MaxBytes = 16MB
	)
	$since = ConvertTo-AcaUtcDateTime $SinceUtc
	$until = ConvertTo-AcaUtcDateTime $UntilUtc
	$byReplica = [System.Collections.Generic.SortedDictionary[string, System.Collections.Generic.List[object]]]::new([StringComparer]::Ordinal)
	foreach ($c in @($Counts)) {
		if ($null -eq $c -or [long]$c.n -le 0) { continue }
		$r = [string]$c.ContainerGroupName_s
		if (-not $byReplica.ContainsKey($r)) { $byReplica[$r] = [System.Collections.Generic.List[object]]::new() }
		$byReplica[$r].Add([pscustomobject]@{ Minute = (ConvertTo-AcaUtcDateTime $c.m); Rows = [long]$c.n; Bytes = [long]$c.bytes })
	}
	$plan = [System.Collections.Generic.List[object]]::new()
	foreach ($r in $byReplica.Keys) {
		$minutes = @($byReplica[$r] | Sort-Object -Property Minute)
		$groups = [System.Collections.Generic.List[object]]::new()
		$cur = $null
		foreach ($m in $minutes) {
			if ($null -ne $cur -and (($cur.Rows + $m.Rows) -gt $MaxRows -or ($cur.Bytes + $m.Bytes) -gt $MaxBytes)) {
				$groups.Add($cur); $cur = $null
			}
			if ($null -eq $cur) { $cur = [pscustomobject]@{ Start = $m.Minute; Rows = 0L; Bytes = 0L } }
			$cur.Rows += $m.Rows; $cur.Bytes += $m.Bytes
		}
		if ($null -ne $cur) { $groups.Add($cur) }
		for ($i = 0; $i -lt $groups.Count; $i++) {
			$last = $i -eq $groups.Count - 1
			$plan.Add([pscustomobject]@{
				Replica      = $r
				StartUtc     = if ($i -eq 0) { $since } else { $groups[$i].Start }
				EndUtc       = if ($last) { $until } else { $groups[$i + 1].Start }
				EndInclusive = $last
				Rows         = $groups[$i].Rows
				Bytes        = $groups[$i].Bytes
			})
		}
	}
	return $plan.ToArray()
}

function Merge-AcaSiloLogRows {
	<#
	.SYNOPSIS
		Merge silo-log rows fetched by independent slices into one
		deterministic order: TimeGenerated, then replica, then line text
		(ordinal) - the order the single global query used to impose.
	#>
	[CmdletBinding()] param([AllowEmptyCollection()][object[]] $Rows)
	$items = @($Rows | Where-Object { $null -ne $_ })
	if ($items.Count -eq 0) { return }
	$keys = [string[]]::new($items.Count)
	for ($i = 0; $i -lt $items.Count; $i++) {
		$ticks = (ConvertTo-AcaUtcDateTime $items[$i].TimeGenerated).Ticks
		$keys[$i] = $ticks.ToString('D20', [System.Globalization.CultureInfo]::InvariantCulture) + [char]0 + [string]$items[$i].ContainerGroupName_s + [char]0 + [string]$items[$i].Log_s
	}
	$arr = [object[]]$items
	# Cast explicitly: the generic overload PowerShell otherwise binds sorts a copy of the items.
	[Array]::Sort([Array]$keys, [Array]$arr, [System.Collections.IComparer][StringComparer]::Ordinal)
	return $arr
}

function Get-AcaSiloLog {
	<#
	.SYNOPSIS
		Harvest the silo app's console output for a time window.
	.DESCRIPTION
		In cluster ingest mode the measurement engine runs inside the
		producer, so the producer's log carries the per-second `[silo] t=`
		throughput lines and the silos carry none. The silos still run the
		PhaseA diagnostic reporter, so the per-call latency histograms
		(`[phaseA] ... instrument=...`) exist only in THEIR logs.

		Both halves are therefore needed, and the cohort writes them into one
		combined file. That is what lets Layer 3 reuse Read-SiloLogStats
		byte-for-byte instead of growing a parallel parser: identical parsing
		is the strongest available guarantee that a Layer 2 number and a
		Layer 3 number mean the same thing.

		By default only `[phaseA]` lines are taken. Restricting to it makes the combined
		log immune to a superseded revision: a silo still running in `tcp`
		ingest mode drives its OWN standalone benchmark and emits the exact
		same `[producer] ...` and `[silo] t=` line shapes, which would
		otherwise be spliced into this cohort's throughput series and silently
		blended into the published number.

		-IncludeDiagnostics retains all console lines, with time and replica
		identity on non-phaseA lines so they cannot enter the throughput series.
		It requires -RevisionName to pin the harvest to the cohort's own silos.
		Because exactly one `az containerapp update` runs per cohort and
		Set-AcaSiloCount retires every superseded revision before the cohort
		starts, the active revision is a one-to-one
		label for this cohort's replica set - a far stronger identification
		than a time window, which a previous cohort's draining container can
		still overlap.

		Orleans' 'Failed to address message' error (Orleans.Messaging[100071])
		is counted rather than harvested. Parking the silos makes every
		in-flight message unroutable at once, and at six silos that logged
		124,000 copies (208 MB) in 30 seconds, after the measurement.
		Each replica's copies become one '[aca-silo ...] suppressed N' line
		with the first and last timestamp, so the burst stays visible.
		Orleans' 'Dropping expired message' warning
		(Orleans.Messaging[101038], Messaging_DroppingExpiredMessage) is
		treated the same way: an overloaded large-tree cohort logged more than
		21,000 per replica. Each suppressed event id gets its own line per
		replica.

		With -IncludeDiagnostics the await-diag watchdog's repetitive lines
		are also reduced server-side unless -RawDiagnostics is given:
		`[await-diag] state=pending` and `state=suppressed` lines (periodic
		re-reports of waits still in flight, and of rate-limited done lines)
		are dropped, and `[await-diag] state=census` lines are cut to the
		latest per replica, census name and UTC minute. `done`, `holder` and
		`holders` lines, and every other line, are kept. No grader reads the
		dropped lines; the per-minute census keeps any time split possible.

		The harvest is planned, then fetched in parallel. All queries share
		one ingestion snapshot (ingestion_time() <= a time pinned once), so
		the slices describe one consistent set of rows. A planner query
		counts rows and bytes per replica per minute; Get-AcaSiloLogSlicePlan
		packs them into per-replica time slices under -SliceMaxRows rows and
		16 MB; the slices run -ThrottleLimit at a time, each with transient
		retries; and Merge-AcaSiloLogRows restores the global order. The
		previous form paged one globally ordered query 5,000 rows at a time,
		and every page re-ran and re-sorted the whole window: a 550,000-line
		harvest took about 1.5 hours. A slice is paged only when one minute
		of one replica exceeds the slice bound.

		-OnlyPrefixes restricts the harvest to lines starting with one of the
		given prefixes (the fast-path census and holders query) and skips the
		suppressed-event count.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][System.Collections.IDictionary] $Context,
		[Parameter(Mandatory)][datetime] $SinceUtc,
		[Parameter(Mandatory)][datetime] $UntilUtc,
		[string] $RevisionName,
		[switch] $IncludeDiagnostics,
		[switch] $RawDiagnostics,
		[string[]] $OnlyPrefixes,
		[ValidateRange(1, 32)][int] $ThrottleLimit = 8,
		[ValidateRange(100, 200000)][int] $SliceMaxRows = 50000
	)
	# Single line - see the rationale in Get-AcaJobLog. A multi-line query is
	# truncated to a bare table scan by az.cmd, which is precisely how this
	# harvest once returned three experiments' worth of unfiltered logs.
	$revFilter = if ($RevisionName) { " | where RevisionName_s == '$RevisionName'" } else { '' }
	if ($IncludeDiagnostics -and -not $RevisionName) { throw 'Silo diagnostics require the cohort RevisionName.' }
	# High-volume Orleans events counted server-side instead of harvested.
	$suppressedEvents = @(
		@{ Id = '100071'; Text = 'Failed to address message' },
		@{ Id = '101038'; Text = 'Dropping expired message' }
	)
	$noise = (@($suppressedEvents | ForEach-Object { "Log_s contains 'Messaging[$($_.Id)]'" }) -join ' or ')
	$eventCase = 'case(' + (@($suppressedEvents | ForEach-Object { "Log_s contains 'Messaging[$($_.Id)]', '$($_.Id)'" }) -join ', ') + ", '')"
	$lineFilter = if ($IncludeDiagnostics) { " | where not($noise)" } else { " | where Log_s startswith '[phaseA]'" }
	if ($OnlyPrefixes) {
		$lineFilter += ' | where ' + (@($OnlyPrefixes | ForEach-Object { "Log_s startswith '$($_ -replace "'", "\'")'" }) -join ' or ')
	}
	$reduce = $IncludeDiagnostics -and -not $RawDiagnostics
	if ($reduce) {
		$lineFilter += " | where not(Log_s startswith '[await-diag] state=pending ' or Log_s startswith '[await-diag] state=suppressed ')"
	}
	# Freeze ingestion membership across every query of the harvest.
	$snapshot = [datetime]::UtcNow.ToString('o')
	$windowFilter = "where TimeGenerated between (datetime($($SinceUtc.ToString('o'))) .. datetime($($UntilUtc.ToString('o')))) | where ingestion_time() <= datetime($snapshot) | where ContainerAppName_s == '$($Context.siloApp)'$revFilter"
	# The rows of one replica and time range, reduced, as TimeGenerated,
	# ContainerGroupName_s, Log_s. Census lines keep the latest per replica,
	# census name (the third space-separated token, 'region=<name>') and minute.
	$source = {
		param([string] $Range)
		$base = "ContainerAppConsoleLogs_CL | $windowFilter$Range$lineFilter | project TimeGenerated, ContainerGroupName_s, Log_s"
		if (-not $reduce) { return $base }
		$census = "Log_s startswith '[await-diag] state=census '"
		return "let src = $base; union (src | where not($census)), (src | where $census | summarize arg_max(TimeGenerated, Log_s) by ContainerGroupName_s, cn = tostring(split(Log_s, ' ')[2]), cm = bin(TimeGenerated, 1m) | project TimeGenerated, ContainerGroupName_s, Log_s)"
	}
	$query = {
		param([string] $Kql, [string] $What)
		$json = Invoke-Az @('monitor', 'log-analytics', 'query', '--workspace', $Context.workspaceId, '--analytics-query', $Kql, '-o', 'json') -AllowFailure -TransientRetries 3
		if ($LASTEXITCODE -ne 0) { throw "[aca] silo log $What query failed. Query: $Kql" }
		# @() around the whole if: an if-statement assignment unrolls its
		# value, so an empty result ('[]') arrives as $null, and $null.Count
		# throws under strict mode, failing the cohort's harvest.
		return , @(if ($json -and $json.Trim()) { $json | ConvertFrom-Json -ErrorAction Stop })
	}

	$planKql = "$(& $source '') | summarize n = count(), bytes = sum(strlen(Log_s)) by ContainerGroupName_s, m = bin(TimeGenerated, 1m) | order by ContainerGroupName_s asc, m asc"
	$counts = & $query $planKql 'plan'
	$plan = @(Get-AcaSiloLogSlicePlan -Counts $counts -SinceUtc $SinceUtc -UntilUtc $UntilUtc -MaxRows $SliceMaxRows)
	$planned = 0L; foreach ($s in $plan) { $planned += $s.Rows }
	if ($planned -ge 3000000) { throw "[aca] silo log harvest of $planned rows exceeds its 3,000,000-row limit; diagnostics would be truncated." }
	$sliceQueries = @(foreach ($s in $plan) {
		$end = if ($s.EndInclusive) { '<=' } else { '<' }
		$range = " | where ContainerGroupName_s == '$($s.Replica)' and TimeGenerated >= datetime($($s.StartUtc.ToString('o'))) and TimeGenerated $end datetime($($s.EndUtc.ToString('o')))"
		$kql = & $source $range
		# A slice over the bound is one minute of one replica too large to
		# split further: page it, ordered, within the slice only.
		$pages = [Math]::Max(1, [int][Math]::Ceiling($s.Rows / [double]$SliceMaxRows))
		if ($pages -eq 1) { $kql }
		else {
			for ($p = 0; $p -lt $pages; $p++) {
				"$kql | order by TimeGenerated asc, Log_s asc | serialize row = row_number() | where row > $($p * $SliceMaxRows) and row <= $(($p + 1) * $SliceMaxRows) | project-away row"
			}
		}
	})

	$fetched = [System.Collections.Generic.List[object]]::new()
	if ($ThrottleLimit -le 1 -or $sliceQueries.Count -le 1) {
		foreach ($kql in $sliceQueries) { foreach ($row in (& $query $kql 'slice')) { $fetched.Add($row) } }
	} else {
		# Runspaces start empty: carry the az helpers in by definition.
		$defs = @{}
		foreach ($f in 'Invoke-Az', 'Test-AzTransientFailure', 'Complete-AzOutput') { $defs[$f] = (Get-Item "function:$f").ScriptBlock.ToString() }
		$workspace = [string]$Context.workspaceId
		$results = @($sliceQueries | ForEach-Object -ThrottleLimit $ThrottleLimit -Parallel {
			$d = $using:defs
			foreach ($k in $d.Keys) { Set-Item -Path "function:$k" -Value ([scriptblock]::Create($d[$k])) }
			$kql = $_
			try {
				$json = Invoke-Az @('monitor', 'log-analytics', 'query', '--workspace', $using:workspace, '--analytics-query', $kql, '-o', 'json') -AllowFailure -TransientRetries 3
				if ($LASTEXITCODE -ne 0) { throw "exit $LASTEXITCODE" }
				[pscustomobject]@{ Kql = $kql; Error = $null; Rows = @(if ($json -and $json.Trim()) { $json | ConvertFrom-Json -ErrorAction Stop }) }
			} catch {
				[pscustomobject]@{ Kql = $kql; Error = [string]$_; Rows = @() }
			}
		})
		$failed = @($results | Where-Object { $_.Error })
		if ($failed.Count -gt 0) { throw "[aca] silo log slice query failed ($($failed[0].Error)). Query: $($failed[0].Kql)" }
		foreach ($r in $results) { foreach ($row in @($r.Rows)) { $fetched.Add($row) } }
	}
	if ($fetched.Count -ne $planned) {
		Write-Warning "[aca] silo log harvest fetched $($fetched.Count) row(s) against $planned planned from $($sliceQueries.Count) slice query(ies)."
	}
	$rows = @(Merge-AcaSiloLogRows -Rows $fetched.ToArray())

	$suppressed = @()
	if ($IncludeDiagnostics -and -not $OnlyPrefixes) {
		$countQuery = "ContainerAppConsoleLogs_CL | $windowFilter | where $noise | extend e = $eventCase | summarize n = count(), t0 = min(TimeGenerated), t1 = max(TimeGenerated) by ContainerGroupName_s, e | order by ContainerGroupName_s asc, e asc"
		$counts = & $query $countQuery 'count'
		$suppressed = @($counts | Where-Object { $_ -and [long]$_.n -gt 0 } | ForEach-Object {
			$row = $_
			$id = [string]$row.e
			$text = @($suppressedEvents | Where-Object { $_.Id -eq $id } | ForEach-Object { $_.Text })[0]
			"[aca-silo time=$($row.t0) replica=$($row.ContainerGroupName_s)] suppressed $([long]$row.n) '$text' lines (Orleans.Messaging[$id]) up to $($row.t1); counted, not harvested"
		})
	}
	return @(@($rows | ForEach-Object {
		if ($IncludeDiagnostics -and -not $_.Log_s.StartsWith('[phaseA]')) {
			"[aca-silo time=$($_.TimeGenerated) replica=$($_.ContainerGroupName_s)] $($_.Log_s)"
		} else { $_.Log_s }
	}) + $suppressed)
}

function Invoke-AcaTeardown {
	<#
	.SYNOPSIS
		Delete a run's resource group, but only after proving the rig owns it.
	.DESCRIPTION
		Two-step on purpose. The ownership assertion runs first and throws on
		any mismatch, so a wrong prefix fails loudly and deletes nothing. Only
		then is the group deleted.

		The delete is NOT --no-wait by default: an unattended sweep that fires
		a delete and exits cannot tell a queued delete from a refused one, and
		"no containers left running" is a guarantee the caller has to be able
		to verify. Pass -NoWait when a human is watching.
	#>
	[CmdletBinding()] param(
		[Parameter(Mandatory)][string] $NamePrefix,
		[switch] $NoWait
	)
	$rg = "rg-$NamePrefix"
	if (-not (Test-AzGroupExists -Name $rg)) {
		Write-Host "[aca] teardown: $rg already gone" -ForegroundColor DarkGray
		return
	}
	Assert-AcaRunGroup -ResourceGroup $rg -NamePrefix $NamePrefix

	Write-Host "[aca] teardown: deleting $rg (ownership tag verified)" -ForegroundColor Cyan
	$deleteArgs = @('group', 'delete', '--name', $rg, '--yes')
	if ($NoWait) { $deleteArgs += '--no-wait' }
	Invoke-Az $deleteArgs -AllowFailure -PassthruOutput

	if (-not $NoWait) {
		if (Test-AzGroupExists -Name $rg) {
			Write-Warning "[aca] teardown: $rg still exists after delete returned. Verify manually: az group delete --name $rg --yes"
		} else {
			Write-Host "[aca] teardown: $rg deleted" -ForegroundColor Green
		}
	}
}

function Assert-NoStrayBenchContainers {
	<#
	.SYNOPSIS
		Report any container app in the subscription that belongs to this rig.
	.DESCRIPTION
		The end-of-run safety net. Billed compute left running after an
		interrupted sweep is invisible until the invoice arrives, so the sweep
		asserts the steady state it expects - zero rig container apps - rather
		than assuming its own teardown worked.

		Scoped by the run tag, so a container app belonging to something else
		entirely is reported as untouched context and never acted upon.
	#>
	[CmdletBinding()] param([string] $NamePrefix)
	$json = Invoke-Az @('containerapp', 'list', '-o', 'json') -AllowFailure
	if ($LASTEXITCODE -ne 0 -or -not $json -or -not $json.Trim()) { return @() }
	try { $apps = @($json | ConvertFrom-Json) } catch { return @() }
	$stray = @()
	foreach ($a in $apps) {
		$rg = $a.resourceGroup
		if ($NamePrefix -and $rg -ne "rg-$NamePrefix") { continue }
		$stray += [pscustomobject]@{ Name = $a.name; ResourceGroup = $rg }
	}
	if ($stray.Count -gt 0) {
		Write-Warning "[aca] $($stray.Count) container app(s) still present: $($stray.Name -join ', ')"
	} else {
		Write-Host '[aca] verified: no rig container apps running' -ForegroundColor Green
	}
	return $stray
}
