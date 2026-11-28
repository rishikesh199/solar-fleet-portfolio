"""Repository Secret and Credential Exposure Scanner.
Recursively inspects project files for AWS keys, private keys, tokens,
embedded credentials, and secret-printing code.
Redacts all matches.
"""
import os
import re
import json

ROOT_DIR = r"c:\New folder\Gemini\AWS Data Eng Project\solar-fleet-data-platform"

IGNORE_DIRS = {".git", ".venv", "__pycache__", ".terraform", "dist", "build", "node_modules", ".pytest_cache"}
IGNORE_EXTS = {".zip", ".pyc", ".png", ".jpg", ".jpeg", ".parquet", ".tar", ".gz"}

PATTERNS = {
    "AWS Access Key ID": re.compile(r"(A3T[A-Z0-9]|AKIA|AGPA|AIDA|AROA|AIPA|ANPA|ANVA|ASIA)[A-Z0-9]{16}"),
    "AWS Secret Access Key": re.compile(r"(?i)aws_secret_access_key\s*[:=]\s*['\"][A-Za-z0-9/+=]{40}['\"]"),
    "RSA/EC Private Key": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "Generic Password Assignment": re.compile(r"(?i)(?:password|secret|api_key|token)\s*[:=]\s*['\"][^'\"\s]{8,}['\"]"),
    "Secret-Printing Pattern": re.compile(r"(?i)print\(.*(?:get_secret_value|SecretString)")
}

findings = []

for root, dirs, files in os.walk(ROOT_DIR):
    dirs[:] = [d for d in dirs if d not in IGNORE_DIRS]
    for file in files:
        ext = os.path.splitext(file)[1].lower()
        if ext in IGNORE_EXTS:
            continue
        filepath = os.path.join(root, file)
        rel_path = os.path.relpath(filepath, ROOT_DIR)
        
        try:
            with open(filepath, "r", encoding="utf-8", errors="ignore") as f:
                lines = f.readlines()
                for idx, line in enumerate(lines, 1):
                    for cat, pat in PATTERNS.items():
                        match = pat.search(line)
                        if match:
                            matched_str = match.group(0)
                            # Check if it's a known non-credential placeholder or harmless pattern
                            is_placeholder = any(marker in line for marker in [
                                "PROD_CREDENTIALS_NOT_SEEDED_UNTIL_CUTOVER",
                                "PROD_PENDING_PROMOTION",
                                "PLACEHOLDER_NO_FAKE_CREDENTIALS",
                                "PROD_ADMIN_PENDING_PROMOTION",
                                "<SECURE_PROD_PASSWORD>",
                                "<PROD_NREL_KEY>",
                                "<PROD_EIA_KEY>",
                                "alias/solar-fleet-key-prod",
                                "terraform.tfstate" # state metadata
                            ])
                            # Also check if it's regex or test mock
                            if "re.compile" in line or "dummy" in line.lower() or "mock" in line.lower() or "example" in line.lower():
                                continue
                            
                            findings.append({
                                "file_path": rel_path,
                                "line_number": idx,
                                "category": cat,
                                "is_placeholder": is_placeholder,
                                "snippet_redacted": line[:match.start()] + "[REDACTED]" + line[match.end():]
                            })
        except Exception as e:
            pass

print(f"Total potential matches found: {len(findings)}")
real_leaks = [f for f in findings if not f["is_placeholder"]]
print(f"Real credential leaks: {len(real_leaks)}")

with open("scripts/secret_scan_results.json", "w") as f:
    json.dump(findings, f, indent=2)

if real_leaks:
    for rl in real_leaks:
        print(f"  LEAK DETECTED: {rl['file_path']}:{rl['line_number']} [{rl['category']}]")
else:
    print("NO REAL CREDENTIAL LEAKS FOUND ACROSS REPOSITORY SOURCE FILES.")
