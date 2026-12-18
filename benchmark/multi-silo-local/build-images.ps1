<#
.SYNOPSIS
	Builds the local multi-silo rig's images from the current checkout.

.DESCRIPTION
	Publishes the azure-throughput Silo and Producer on the host (so NuGet
	restore uses the host's configuration rather than the container's), then
	wraps each publish output in a runtime-only image:

	  lattice-msl-silo:<Tag>
	  lattice-msl-producer:<Tag>
	  lattice-msl-netem:local   (alpine + iproute2, built once)

	Build one tag per code arm (for example 'base' from main and 'cand' from a
	candidate branch) and pass it to run-cohort.ps1 -ImageTag.

.PARAMETER Tag
	Image tag for this build, for example 'base' or 'cand'.

.PARAMETER RepoRoot
	Checkout to publish from. Defaults to the repository containing this script.
#>
[CmdletBinding()]
param(
	[Parameter(Mandatory)] [ValidatePattern('^[a-z0-9][a-z0-9_.-]{0,63}$')] [string] $Tag,
	[string] $RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$publishRoot = Join-Path $RepoRoot "benchmark\.run\msl\publish-$Tag"
if (Test-Path $publishRoot) { Remove-Item -Recurse -Force $publishRoot }

$apps = @(
	@{ Name = 'silo'; Project = 'benchmark\azure-throughput\Silo\VehicleFleetSimulator.AzureThroughput.Silo.csproj'; Dll = 'VehicleFleetSimulator.AzureThroughput.Silo.dll' },
	@{ Name = 'producer'; Project = 'benchmark\azure-throughput\Producer\VehicleFleetSimulator.AzureThroughput.Producer.csproj'; Dll = 'VehicleFleetSimulator.AzureThroughput.Producer.dll' }
)

$sha = (git -C $RepoRoot rev-parse --short=12 HEAD).Trim()
$dirty = if (git -C $RepoRoot status --porcelain --untracked-files=no) { '-dirty' } else { '' }

foreach ($app in $apps) {
	$out = Join-Path $publishRoot $app.Name
	Write-Host "[build] publishing $($app.Name) from $RepoRoot ($sha$dirty)" -ForegroundColor Cyan
	dotnet publish (Join-Path $RepoRoot $app.Project) -c Release -o $out -nologo -v q
	if ($LASTEXITCODE -ne 0) { throw "dotnet publish failed for $($app.Name)." }
	Set-Content -Path (Join-Path $out 'msl-revision.txt') -Value "$sha$dirty" -Encoding ascii

	$image = "lattice-msl-$($app.Name):$Tag"
	docker build -q -f (Join-Path $PSScriptRoot 'Dockerfile') --build-arg "APP_DLL=$($app.Dll)" `
		--label "lattice.msl.revision=$sha$dirty" -t $image $out | Out-Null
	if ($LASTEXITCODE -ne 0) { throw "docker build failed for $image." }
	Write-Host "[build] $image <- $sha$dirty" -ForegroundColor Green
}

docker image inspect lattice-msl-netem:local *> $null
if ($LASTEXITCODE -ne 0) {
	docker build -q -f (Join-Path $PSScriptRoot 'netem.Dockerfile') -t lattice-msl-netem:local $PSScriptRoot | Out-Null
	if ($LASTEXITCODE -ne 0) { throw 'docker build failed for lattice-msl-netem:local.' }
	Write-Host '[build] lattice-msl-netem:local' -ForegroundColor Green
}
