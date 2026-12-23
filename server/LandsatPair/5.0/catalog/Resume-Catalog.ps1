param(
    [string]$EntryPoint,
    [string]$Python = 'python'
)
$ErrorActionPreference = 'Stop'

Push-Location -LiteralPath $PSScriptRoot
try {
    if (-not $EntryPoint) {
        $staged = Join-Path $PSScriptRoot 'scheduler_v1_3\landsat_mpc_catalog.py'
        $EntryPoint = if (Test-Path -LiteralPath $staged) {
            $staged
        } else {
            Join-Path $PSScriptRoot 'landsat_mpc_catalog.py'
        }
    }
    $plan = Get-Content -Raw -Encoding UTF8 -LiteralPath 'scopes_plan.json' | ConvertFrom-Json
    if ($plan.state -ne 'complete' -or $plan.scope_count -lt 1) {
        throw 'Incomplete grid and month plan'
    }
    $scopeFile = [string]$plan.scopes_csv
    if ((Get-FileHash -LiteralPath $scopeFile -Algorithm SHA256).Hash -ne $plan.scopes_sha256) {
        throw 'Grid and month plan SHA-256 mismatch'
    }
    & $Python -B -X utf8 -u $EntryPoint query --snapshot-dir snapshot --scopes $scopeFile --out catalog_run --recent-days 30 --verified-evidence verified_windows.json --stac-interval 0.25 --local-workers 8 --commit-batch 32
    exit $LASTEXITCODE
} finally {
    Pop-Location
}
