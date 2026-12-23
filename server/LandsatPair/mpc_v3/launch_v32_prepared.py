"""Prepared V3.2 launcher. Preview unless explicitly passed --execute."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from datetime import datetime

HERE = Path(__file__).resolve().parent
PYTHON = Path(r"C:\Users\example\AppData\Local\Python\pythoncore-3.15-64\python.exe")
ENTRY = HERE / "landsat_mpc_v32_complete.py"
LOG_DIR = Path(r"D:\example\LandsatPair\worklog\LandsatPair\run_logs")
EXPECTED_SHA256 = "dbf206486c8990ca7ac345a5b62ab0c282a789143287b8f56e109308676342bb"
SETTINGS = {
    "--queue": "both",
    "--workers": "64",
    "--group-batches": "36",
    "--cache-mb": "10240",
    "--handles": "128",
    "--input-cache-mb": "20480",
    "--transaction-scenes": "32",
    "--flush-ms": "100",
    "--tile-degrees": "1.0",
    "--time-days": "16",
    "--stall-seconds": "180",
}

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if not PYTHON.is_file():
        raise FileNotFoundError(PYTHON)
    if hashlib.sha256(ENTRY.read_bytes()).hexdigest() != EXPECTED_SHA256:
        raise RuntimeError("V3.2 source hash differs from the reviewed version.")
    command = [str(PYTHON), "-X", "faulthandler", "-X", "utf8", "-u",
               str(ENTRY), "--execute"]
    for key, value in SETTINGS.items():
        command.extend([key, value])
    print(json.dumps(SETTINGS, ensure_ascii=False, indent=2), flush=True)
    print(subprocess.list2cmdline(command), flush=True)
    if not args.execute:
        print("PREVIEW ONLY: matching not started.", flush=True)
        return 0
    # Refuse any existing production or test worker; do not terminate anything.
    check = r"Get-CimInstance Win32_Process | Where-Object {$_.Name -match '^python.*\.exe$' -and $_.CommandLine -match 'run_mpc_optimized_server\.py|landsat_mpc_optimized\.py|run_mpc_with_log|landsat_mpc_scene_reuse\.py|landsat_mpc_v3[12]?_complete\.py|run_v3\.py|pilot_v32'} | Select-Object -ExpandProperty ProcessId"
    live = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", check],
                          check=True, capture_output=True, text=True, timeout=30)
    if live.stdout.strip():
        raise RuntimeError("Existing MPC process detected; no process was stopped.")
    # The original V3.2 entry also checks V2 and acquires its own writer lock.
    log = LOG_DIR / ("mpc_v32_" + datetime.now().strftime("%Y%m%d_%H%M%S_%f") + ".log")
    with log.open("x", encoding="utf-8", buffering=1) as f:
        print("Log:", log, flush=True)
        f.write("Command: " + subprocess.list2cmdline(command) + "\n")
        with subprocess.Popen(command, cwd=HERE, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, encoding="utf-8", errors="replace",
                              bufsize=1) as process:
            for line in process.stdout:
                f.write(line)
                print(line, end="", flush=True)
            code = process.wait()
        f.write(f"Launcher exit code: {code}\n")
    return code

if __name__ == "__main__":
    sys.exit(main())
