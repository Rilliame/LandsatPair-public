# User-approved V3.2 tuning, 2026-12-04. No matching without -Execute.
param([switch]$Execute)
$ErrorActionPreference = 'Stop'
$python = 'C:\Users\example\AppData\Local\Python\pythoncore-3.15-64\python.exe'
$script = Join-Path $PSScriptRoot 'landsat_mpc_v32_complete.py'
$expectedHash = 'DBF206486C8990CA7AC345A5B62AB0C282A789143287B8F56E109308676342BB'
$logDir = 'D:\example\LandsatPair\worklog\LandsatPair\run_logs'
$launchArgs = @('-X','faulthandler','-X','utf8','-u',$script,
    '--execute','--queue','both','--workers','64','--group-batches','36',
    '--cache-mb','10240','--handles','128','--input-cache-mb','20480',
    '--transaction-scenes','32','--flush-ms','100','--tile-degrees','1.0',
    '--time-days','16','--stall-seconds','180')
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Python interpreter missing' }
if ((Get-FileHash -LiteralPath $script -Algorithm SHA256).Hash -ne $expectedHash) { throw 'V3.2 source hash differs from reviewed version' }
Write-Host ('Python: ' + $python)
Write-Host ('Arguments: ' + ($launchArgs -join ' '))
if (-not $Execute) { Write-Host 'PREVIEW ONLY: matching not started.'; return }
$live = @(Get-CimInstance Win32_Process | Where-Object {
    $_.Name -match '^python.*\.exe$' -and $_.CommandLine -match 'run_mpc_optimized_server\.py|landsat_mpc_optimized\.py|run_mpc_with_log|landsat_mpc_scene_reuse\.py|landsat_mpc_v3[12]?_complete\.py|run_v3\.py|pilot_v32'
})
if ($live.Count -ne 0) { throw 'Existing MPC process detected. No process was stopped.' }
if (-not (Test-Path -LiteralPath $logDir -PathType Container)) { throw 'Log directory missing' }
$log = Join-Path $logDir ('mpc_v32_' + (Get-Date -Format 'yyyyMMdd_HHmmss_fff') + '.log')
if (Test-Path -LiteralPath $log) { throw 'Log already exists' }
Push-Location -LiteralPath $PSScriptRoot
try {
    [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
    $env:PYTHONIOENCODING = 'utf-8'
    Write-Host ('Log: ' + $log)
    # Merge stdout/stderr and persist UTF-8 log; preserve native exit code.
    $ErrorActionPreference = 'Continue'
    & $python @launchArgs 2>&1 | ForEach-Object { $line = $_.ToString(); $line | Out-File -LiteralPath $log -Encoding utf8 -Append; $line }
    $code = $LASTEXITCODE
    ('Launcher exit code: ' + $code) | Out-File -LiteralPath $log -Encoding utf8 -Append
    if ($code -ne 0) { throw ('V3.2 exited with code ' + $code) }
} finally { Pop-Location }