"""Verify captured source bytes, Python syntax, JSON, and common secret patterns."""
import ast
import hashlib
import json
import re
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PATTERNS = {
    "private_key": re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----"),
    "github_token": re.compile(r"(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,})"),
    "aws_access_key": re.compile(r"(?:AKIA|ASIA)[A-Z0-9]{16}"),
    "url_credentials": re.compile(r"https?://[^/\s:@]+:[^/\s@]+@"),
    "sas_signature": re.compile(r"[?&]sig=[A-Za-z0-9%+/=]{16,}"),
    "secret_literal": re.compile(r'''(?i)\b(?:password|passwd|client_secret|access_token|refresh_token|api_key)\s*[:=]\s*["']([^"'\r\n]{8,})["']'''),
}
DATA_SUFFIXES = {".parquet", ".csv", ".sqlite", ".db", ".tif", ".tiff", ".zip", ".7z", ".b64", ".exe", ".pem", ".key", ".p12"}


def main():
    problems = []
    verified = 0
    for name in ("server_source_manifest.json", "local_source_manifest.json"):
        records = json.loads((ROOT / "docs" / name).read_text(encoding="utf-8"))
        for record in records:
            path = ROOT / record.get("path", record.get("duplicate_of", ""))
            if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != record["sha256"]:
                problems.append({"path": str(path.relative_to(ROOT)), "check": "source_sha256"})
            else:
                verified += 1

    python_files = embedded_modules = json_files = scanned_files = 0
    for path in sorted(ROOT.rglob("*")):
        if not path.is_file() or ".git" in path.relative_to(ROOT).parts:
            continue
        relative = path.relative_to(ROOT).as_posix()
        data = path.read_bytes()
        if path.suffix.lower() in DATA_SUFFIXES or ".sqlite-" in path.name:
            problems.append({"path": relative, "check": "excluded_artifact"})
        if path.suffix == ".json":
            json_files += 1
            try:
                json.loads(data)
            except (ValueError, UnicodeDecodeError) as exc:
                problems.append({"path": relative, "check": "json", "error": str(exc)})
        if path.suffix == ".py" or ".py." in path.name and path.name.endswith(".bak"):
            python_files += 1
            try:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", SyntaxWarning)
                    compile(data, relative, "exec", dont_inherit=True)
                    tree = ast.parse(data, filename=relative)
                    for node in ast.walk(tree):
                        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                                and node.func.id == "_load_embedded_module" and len(node.args) >= 2
                                and isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, str)):
                            compile(node.args[1].value, relative + "::embedded", "exec", dont_inherit=True)
                            embedded_modules += 1
            except (SyntaxError, ValueError) as exc:
                problems.append({"path": relative, "check": "python_syntax", "error": str(exc)})
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError:
            problems.append({"path": relative, "check": "non_utf8_requires_review"})
            continue
        scanned_files += 1
        for category, pattern in PATTERNS.items():
            for match in pattern.finditer(text):
                value = match.group(0)
                if "YOUR_" in value or "EXAMPLE" in value or "placeholder" in value.lower():
                    continue
                problems.append({"path": relative, "line": text.count("\n", 0, match.start()) + 1, "check": category})

    report = {
        "source_records_verified": verified,
        "python_files_compiled": python_files,
        "embedded_modules_compiled": embedded_modules,
        "json_files_parsed": json_files,
        "files_scanned": scanned_files,
        "problems": problems,
        "scope": "No source code is executed. Pattern screening is not an exhaustive security audit.",
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return bool(problems)


if __name__ == "__main__":
    sys.exit(main())
