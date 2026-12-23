$ErrorActionPreference = 'Stop'
$Predecessor = 'D:\example\LandsatPair\LandsatPair\mpc_v434\data_v434\catalog.sqlite'
$Snapshot = 'snapshot'
$Output = 'catalog_run'
$PlanPath = 'scopes_plan.json'
$RecentDays = '30'

function Invoke-Catalog {
    & python -B -X utf8 -u landsat_mpc_catalog.py @args
    if ($LASTEXITCODE -ne 0) {
        throw "目录程序退出码 $LASTEXITCODE"
    }
}

Push-Location -LiteralPath $PSScriptRoot
try {
    $plan = Get-Content -Raw -Encoding UTF8 $PlanPath | ConvertFrom-Json
    if ($plan.state -ne 'complete' -or $plan.scope_count -lt 1) {
        throw '格网月份准备清单缺失或未完成'
    }
    $scopeFile = [string]$plan.scopes_csv
    $digest = (Get-FileHash -LiteralPath $scopeFile -Algorithm SHA256).Hash
    if ($digest -ne $plan.scopes_sha256) {
        throw '格网月份清单与已验证的 SHA-256 不符'
    }
    Invoke-Catalog prepare --snapshot-dir $Snapshot --all
    Invoke-Catalog inherit --from-catalog $Predecessor --snapshot-dir $Snapshot --out $Output --recent-days $RecentDays
    Invoke-Catalog query --snapshot-dir $Snapshot --scopes $scopeFile --out $Output --recent-days $RecentDays --verified-evidence verified_windows.json --stac-interval 0.25 --local-workers 8 --commit-batch 32
} finally {
    Pop-Location
}
