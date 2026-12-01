#!/usr/bin/env pwsh
#requires -Version 7.0
<#
.SYNOPSIS
	Offline regressions for the deploy-aca.ps1 -ReuseRg fast path: the
	resource-inventory cache, the cached role-assignment check, the
	extra-WAL wiring comparison that skips a no-op silo update, and the
	project closure the staged image-build context is cut from. Needs no
	Azure.

.EXAMPLE
	pwsh -File benchmark/azure-throughput/scripts/Test-AcaDeployReuse.ps1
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

$tokens = $null; $errors = $null
$common = [System.Management.Automation.Language.Parser]::ParseFile((Join-Path $PSScriptRoot 'aca-common.ps1'), [ref]$tokens, [ref]$errors)
if ($errors.Count -gt 0) { throw ($errors -join "`n") }
foreach ($fn in $common.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] }, $false)) {
	. ([scriptblock]::Create($fn.Extent.Text))
}

# --- resource inventory -----------------------------------------------------
$inv = ConvertTo-AcaResourceInventory -Resources @(
	[pscustomobject]@{ t = 'Microsoft.Storage/storageAccounts'; n = 'stLatX'; id = '/sub/st' },
	[pscustomobject]@{ t = 'Microsoft.App/containerApps'; n = 'silo-latx'; id = '/sub/silo' },
	$null
)
Assert-Case 'inventory: lookup is case-insensitive' ((Get-AcaInventoryId -Inventory $inv -Type 'microsoft.storage/STORAGEACCOUNTS' -Name 'stlatx') -eq '/sub/st')
Assert-Case 'inventory: a miss answers $null' ($null -eq (Get-AcaInventoryId -Inventory $inv -Type 'Microsoft.App/jobs' -Name 'prod-latx'))
Assert-Case 'inventory: no inventory answers $null' ($null -eq (Get-AcaInventoryId -Inventory $null -Type 'Microsoft.App/containerApps' -Name 'silo-latx'))
Assert-Case 'inventory: empty list is an empty map' ((ConvertTo-AcaResourceInventory -Resources @()).Count -eq 0)

# --- cached role assignments ------------------------------------------------
$ra = @([pscustomobject]@{ roleDefinitionName = 'AcrPull'; scope = '/sub/rg/acr/' })
Assert-Case 'roles: cached assignment matches ignoring case and trailing slash' (Test-AcaRoleAssigned -Assignments $ra -Role 'acrpull' -Scope '/SUB/rg/acr')
Assert-Case 'roles: a different scope is not assigned' (-not (Test-AcaRoleAssigned -Assignments $ra -Role 'AcrPull' -Scope '/sub/rg/other'))
Assert-Case 'roles: no cache falls back to granting' (-not (Test-AcaRoleAssigned -Assignments $null -Role 'AcrPull' -Scope '/sub/rg/acr'))

# --- extra-WAL wiring comparison --------------------------------------------
$app = [pscustomobject]@{ properties = [pscustomobject]@{ template = [pscustomobject]@{ containers = @(
	[pscustomobject]@{ env = @(
		[pscustomobject]@{ name = 'BENCH_WAL_ACCOUNT_URIS'; value = 'https://a,https://b' },
		[pscustomobject]@{ name = 'BENCH_WAL_CONN_1'; secretRef = 'wal-conn-1' },
		[pscustomobject]@{ name = 'OTHER'; value = 'x' }
	) }
) } } }
Assert-Case 'wiring: identical env is current' (Test-AcaSiloWalWiringCurrent -App $app -DesiredEnv @('BENCH_WAL_ACCOUNT_URIS=https://a,https://b', 'BENCH_WAL_CONN_1=secretref:wal-conn-1'))
Assert-Case 'wiring: a changed value takes the update path' (-not (Test-AcaSiloWalWiringCurrent -App $app -DesiredEnv @('BENCH_WAL_ACCOUNT_URIS=https://a,https://b,https://c')))
Assert-Case 'wiring: a missing variable takes the update path' (-not (Test-AcaSiloWalWiringCurrent -App $app -DesiredEnv @('BENCH_WAL_CONN_2=secretref:wal-conn-2')))
Assert-Case 'wiring: a secretref against a plain value is drift' (-not (Test-AcaSiloWalWiringCurrent -App $app -DesiredEnv @('OTHER=secretref:x')))
Assert-Case 'wiring: an app with no containers is not current' (-not (Test-AcaSiloWalWiringCurrent -App ([pscustomobject]@{ properties = [pscustomobject]@{ template = [pscustomobject]@{ containers = @() } } }) -DesiredEnv @('A=1')))

# --- staged build-context closure -------------------------------------------
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$closure = Get-AcaProjectClosure -RepoRoot $repoRoot -ProjectPaths @(
	'benchmark/azure-throughput/Silo/VehicleFleetSimulator.AzureThroughput.Silo.csproj',
	'benchmark/azure-throughput/Producer/VehicleFleetSimulator.AzureThroughput.Producer.csproj'
)
Assert-Case 'closure: includes both image projects' (($closure -contains 'benchmark/azure-throughput/Silo') -and ($closure -contains 'benchmark/azure-throughput/Producer'))
Assert-Case 'closure: follows ProjectReference into src/lattice' ($closure -contains 'src/lattice')
Assert-Case 'closure: includes the root Directory.Build.props' ($closure -contains 'Directory.Build.props')
Assert-Case 'closure: excludes unrelated trees' (-not ($closure | Where-Object { $_ -match '^(docs|docs-site|videos|test)(/|$)' }))

Write-Host "All $passed cases passed." -ForegroundColor Green
