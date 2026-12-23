@echo off
setlocal
pushd "%~dp0"
if errorlevel 1 goto :wrong_folder
if not exist "landsat_mpc_pipeline.py" goto :missing_script
if not exist "landsat_mpc_scene_reuse.py" goto :missing_script

set "LANDSAT_DATA=%~dp0hourly_tables_20261202"
set "LANDSAT_REQUESTS=%LANDSAT_DATA%\requests"
if exist "%LANDSAT_REQUESTS%\ph_alk\source-1.parquet" if exist "%LANDSAT_REQUESTS%\other_only\source-1.parquet" goto :requests_found
set "LANDSAT_REQUESTS=%LANDSAT_DATA%\hourly_tables_20261202\requests"
if not exist "%LANDSAT_REQUESTS%\ph_alk\source-1.parquet" goto :missing_requests
if not exist "%LANDSAT_REQUESTS%\other_only\source-1.parquet" goto :missing_requests

:requests_found
set "PYTHONIOENCODING=utf-8"
set "LANDSAT_HOME=%~dp0"
powershell.exe -NoLogo -NoProfile -Command ^
  "[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false);" ^
  "try { $directory = [IO.Directory]::CreateDirectory((Join-Path $env:LANDSAT_HOME '..\worklog\LandsatPair\run_logs'));" ^
  "$log = Join-Path $directory.FullName ('mpc_' + (Get-Date -Format 'yyyyMMdd_HHmmss_fff') + '_' + $PID + '.log');" ^
  "$writer = [IO.StreamWriter]::new($log, $false, [Text.UTF8Encoding]::new($false));" ^
  "$writer.AutoFlush = $true } catch { Write-Host ('Cannot open the log: ' + $_.Exception.Message); exit 1 };" ^
  "function Report([string]$line) { $clean = $line -replace '(?i)(https?://[^\s?]+)\?[^\s]+', '$1?[redacted]'; $writer.WriteLine($clean); Write-Host $clean };" ^
  "$code = 1;" ^
  "try {" ^
  "  Report ((Get-Date -Format 'yyyy-MM-dd HH:mm:ss') + ' Start hourly MPC.');" ^
  "  Report ('Log file: ' + $log);" ^
  "  $python = Get-Command 'python.exe' -CommandType Application -ErrorAction Stop | Select-Object -First 1;" ^
  "  Report ('Python: ' + $python.Source);" ^
  "  $script = Join-Path $env:LANDSAT_HOME 'landsat_mpc_scene_reuse.py';" ^
  "  $requests = $env:LANDSAT_REQUESTS;" ^
  "  $cache = Join-Path $env:LANDSAT_HOME 'hourly_pixel_cache.sqlite';" ^
  "  function Run-Queue([string]$label, [string]$queue, [string]$output) {" ^
  "    Report ('Starting ' + $label + ' | input: ' + (Join-Path $requests $queue));" ^
  "    & $python.Source -X faulthandler -u $script --input (Join-Path $requests $queue) --output (Join-Path $env:LANDSAT_HOME $output) --pixel-cache $cache 2>&1 | ForEach-Object { Report ($_.ToString()) };" ^
  "    $queueCode = $LASTEXITCODE; Report ($label + ' exit code: ' + $queueCode); return $queueCode;" ^
  "  };" ^
  "  $code = Run-Queue '1/2 pH and total alkalinity' 'ph_alk' 'mpc_hourly_ph_alk';" ^
  "  if ($code -eq 0) { $code = Run-Queue '2/2 Other parameters' 'other_only' 'mpc_hourly_other' }" ^
  "  else { Report 'The first queue failed. The second queue has not started.' }" ^
  "} catch { Report ('Launcher error: ' + $_.Exception.Message) }" ^
  "finally {" ^
  "  Report ((Get-Date -Format 'yyyy-MM-dd HH:mm:ss') + ' Exit code: ' + $code + (' (0x{0:X8})' -f [int]$code));" ^
  "  $writer.Dispose();" ^
  "}; exit $code"

set "LANDSAT_EXIT=%ERRORLEVEL%"
echo(
echo MPC stopped. See the latest log under ..\worklog\LandsatPair\run_logs.
popd
pause
exit /b %LANDSAT_EXIT%

:missing_script
echo Put this launcher beside landsat_mpc_pipeline.py and landsat_mpc_scene_reuse.py.
popd
pause
exit /b 1

:missing_requests
echo Both ph_alk and other_only request queues must be present under hourly_tables_20261202.
popd
pause
exit /b 1

:wrong_folder
echo Unable to open the folder containing this launcher.
pause
exit /b 1
