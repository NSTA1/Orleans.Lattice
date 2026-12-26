<#
.SYNOPSIS
	Builds one silo image of the rolling-upgrade test, or its oracle image.

.DESCRIPTION
	The silo host always comes from this checkout; -LatticeRef or -LatticeRoot
	names the library it runs. Images:

	  lattice-upgrade-silo:<Tag>
	  lattice-upgrade-oracle:local   (-Oracle; built from this checkout)

.EXAMPLE
	./build-upgrade-images.ps1 -Tag v10.6.0 -LatticeRef lattice-v10.6.0
	./build-upgrade-images.ps1 -Tag cand
	./build-upgrade-images.ps1 -Oracle
#>
[CmdletBinding(DefaultParameterSetName = 'Silo')]
param(
	[Parameter(Mandatory, ParameterSetName = 'Silo')] [ValidatePattern('^[a-z0-9][a-z0-9_.]{0,30}$')] [string] $Tag,
	# A tag or commit; checked out into a temporary worktree, which is removed afterwards.
	[Parameter(ParameterSetName = 'Silo')] [string] $LatticeRef,
	# Default for the library when -LatticeRef is not given.
	[Parameter(ParameterSetName = 'Silo')] [string] $LatticeRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).ProviderPath,
	[Parameter(Mandatory, ParameterSetName = 'Oracle')] [switch] $Oracle
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$repo = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).ProviderPath
$name = if ($Oracle) { 'oracle' } else { 'silo' }
$image = if ($Oracle) { 'lattice-upgrade-oracle:local' } else { "lattice-upgrade-silo:$Tag" }
$out = Join-Path $repo "benchmark\.run\msl\publish-upgrade-$(if ($Oracle) { 'oracle' } else { $Tag })"
if (Test-Path $out) { Remove-Item -Recurse -Force $out }

$worktree = $null
# The host is built in a copy, so that builds against different libraries never share an obj folder.
$copy = Join-Path ([IO.Path]::GetTempPath()) "lattice-upgrade-host-$([Guid]::NewGuid().ToString('N').Substring(0, 8))"
try {
	if ($Oracle) {
		$project = Join-Path $PSScriptRoot 'upgrade\Oracle'
		$extra = @()
		$LatticeRoot = $repo
	}
	else {
		if ($LatticeRef) {
			$worktree = Join-Path ([IO.Path]::GetTempPath()) "lattice-upgrade-$([Guid]::NewGuid().ToString('N').Substring(0, 8))"
			git -C $repo worktree add --quiet --detach $worktree $LatticeRef
			if ($LASTEXITCODE -ne 0) { throw "git worktree add failed for '$LatticeRef'." }
			$LatticeRoot = $worktree
		}
		New-Item -ItemType Directory $copy | Out-Null
		Copy-Item (Join-Path $PSScriptRoot 'upgrade\Silo\*') $copy -Include '*.cs', '*.csproj'
		$project = $copy
		$extra = @("-p:LatticeRoot=$LatticeRoot")
	}

	$revision = (git -C $LatticeRoot rev-parse HEAD).Trim() + $(if (git -C $LatticeRoot status --porcelain --untracked-files=no) { '-dirty' } else { '' })
	dotnet publish $project -c Release -o $out -nologo -v q @extra
	if ($LASTEXITCODE -ne 0) { throw "dotnet publish failed for $name." }
	$dll = if ($Oracle) { 'Orleans.Lattice.Benchmark.UpgradeOracle.dll' } else { 'Orleans.Lattice.Benchmark.UpgradeSilo.dll' }
	docker build -q -f (Join-Path $PSScriptRoot 'Dockerfile') --build-arg "APP_DLL=$dll" --label "lattice.msl.revision=$revision" -t $image $out | Out-Null
	if ($LASTEXITCODE -ne 0) { throw "docker build failed for $image." }
	Write-Host "[build] $image <- $revision" -ForegroundColor Green
}
finally {
	if (Test-Path $out) { Remove-Item -Recurse -Force $out }
	if (Test-Path $copy) { Remove-Item -Recurse -Force $copy }
	if ($worktree) { git -C $repo worktree remove --force $worktree }
}
