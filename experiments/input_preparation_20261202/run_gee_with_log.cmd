@echo off
setlocal
pushd "%~dp0"
if errorlevel 1 goto :wrong_folder
if not exist "match_landsat.py" goto :missing_script

set "PYTHONIOENCODING=utf-8"
set "LANDSAT_HOME=%~dp0"
powershell.exe -NoLogo -NoProfile -Command ^
  "[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false);" ^
  "try { $directory = [IO.Directory]::CreateDirectory((Join-Path $env:LANDSAT_HOME '..\worklog\LandsatPair\run_logs'));" ^
  "$log = Join-Path $directory.FullName ('gee_' + (Get-Date -Format 'yyyyMMdd_HHmmss_fff') + '_' + $PID + '.log');" ^
  "$writer = [IO.StreamWriter]::new($log, $false, [Text.UTF8Encoding]::new($false));" ^
  "$writer.AutoFlush = $true } catch { Write-Host ('Cannot open the log: ' + $_.Exception.Message); exit 1 };" ^
  "function Report([string]$line) { $clean = $line -replace '(?i)(https?://[^\s?]+)\?[^\s]+', '$1?[redacted]'; $writer.WriteLine($clean); Write-Host $clean };" ^
  "$code = 1;" ^
  "try {" ^
  "  Report ((Get-Date -Format 'yyyy-MM-dd HH:mm:ss') + ' Start GEE.');" ^
  "  Report ('Log file: ' + $log);" ^
  "  $python = Get-Command 'python.exe' -CommandType Application -ErrorAction Stop | Select-Object -First 1;" ^
  "  Report ('Python: ' + $python.Source);" ^
  "  & $python.Source -X faulthandler -u (Join-Path $env:LANDSAT_HOME 'match_landsat.py') 2>&1 | ForEach-Object { Report ($_.ToString()) };" ^
  "  $code = $LASTEXITCODE;" ^
  "} catch { Report ('Launcher error: ' + $_.Exception.Message) }" ^
  "finally {" ^
  "  Report ((Get-Date -Format 'yyyy-MM-dd HH:mm:ss') + ' Exit code: ' + $code + (' (0x{0:X8})' -f [int]$code));" ^
  "  $writer.Dispose();" ^
  "}; exit $code"

set "LANDSAT_EXIT=%ERRORLEVEL%"
echo(
echo GEE stopped. See the latest log under ..\worklog\LandsatPair\run_logs.
popd
pause
exit /b %LANDSAT_EXIT%

:missing_script
echo Put this launcher in the same folder as match_landsat.py.
popd
pause
exit /b 1

:wrong_folder
echo Unable to open the folder containing this launcher.
pause
exit /b 1
