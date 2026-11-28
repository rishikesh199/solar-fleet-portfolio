"""Package Python ingestion code and utilities into Lambda deployment archives with locked dependencies."""
import argparse
import importlib.metadata as importlib_metadata
import os
import re
import shutil
import site
import sys
import sysconfig
import zipfile
from pathlib import Path
from typing import Dict, Optional


DEPENDENCY_PACKAGES = [
    "requests",
    "urllib3",
    "certifi",
    "idna",
    "charset_normalizer",
]

# Patterns to exclude from packaged dependency libraries (especially native binaries)
EXCLUDE_PATTERNS = ["__pycache__", "*.pyc", "*.pyd", "*.dll", "*.so", "*.dist-info", "*.egg-info"]
CODE_EXCLUDE_PATTERNS = EXCLUDE_PATTERNS + [".env*", "*.pem", "*.key", "*.tfstate*", "tfplan*", "*.tfvars"]


def _load_pinned_lambda_requirements(req_path: Path) -> Dict[str, str]:
    pins: Dict[str, str] = {}
    if not req_path.exists():
        return pins
    for raw in req_path.read_text(encoding="utf-8").splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line or "==" not in line:
            continue
        name, ver = line.split("==", 1)
        pins[name.strip().lower().replace("_", "-")] = ver.strip()
    return pins


def _normalize_pep440(ver: str) -> str:
    return ".".join(str(int(part)) if part.isdigit() else part for part in ver.split("."))


def _verify_staged_dependency_versions(site_packages: Path, pins: Dict[str, str]) -> None:
    if not pins:
        return
    installed: Dict[str, str] = {}
    for dist in importlib_metadata.distributions(path=[str(site_packages)]):
        name = (dist.metadata.get("Name") or "").strip().lower().replace("_", "-")
        if name:
            installed[name] = dist.version
    mismatches = []
    for pkg, expected_ver in pins.items():
        actual = installed.get(pkg)
        if not actual:
            mismatches.append(f"{pkg}: missing in {site_packages} (expected {expected_ver})")
        elif _normalize_pep440(actual) != _normalize_pep440(expected_ver):
            mismatches.append(f"{pkg}: found {actual} in {site_packages}, expected {expected_ver}")
    if mismatches:
        raise RuntimeError(
            "Refusing to package Lambda bundle with unverified/stale dependencies: " + "; ".join(mismatches)
        )


def build_lambda_bundle(
    site_packages_dir: Optional[Path] = None,
    verify_pins: bool = True,
) -> Path:
    project_root = Path(__file__).resolve().parent.parent
    dist_dir = project_root / "dist"
    stage_dir = dist_dir / "lambda_stage"
    output_zip = dist_dir / "lambda_bundle.zip"
    tf_lambda_dir = project_root / "infra" / "terraform" / "modules" / "lambda"
    tf_target_zip = tf_lambda_dir / "lambda_bundle.zip"

    # Clean previous build
    if stage_dir.exists():
        shutil.rmtree(stage_dir)
    stage_dir.mkdir(parents=True, exist_ok=True)

    # 1. Copy ingestion package
    shutil.copytree(
        project_root / "ingestion",
        stage_dir / "ingestion",
        ignore=shutil.ignore_patterns(*CODE_EXCLUDE_PATTERNS),
    )
    for sub in (stage_dir / "ingestion").iterdir():
        if sub.is_dir() and not (sub / "__init__.py").exists():
            (sub / "__init__.py").write_text(f'"""{sub.name} package."""\n', encoding="utf-8")

    # 2. Copy glue/utils package
    glue_target = stage_dir / "glue"
    glue_target.mkdir(parents=True, exist_ok=True)
    (glue_target / "__init__.py").write_text('"""Glue package."""\n', encoding="utf-8")

    shutil.copytree(
        project_root / "glue" / "utils",
        glue_target / "utils",
        ignore=shutil.ignore_patterns(*CODE_EXCLUDE_PATTERNS),
    )

    # 3. Resolve pure-Python runtime dependency directory (prefer explicit / active env over legacy .venv)
    candidate_paths = []
    if site_packages_dir is not None:
        candidate_paths.append(Path(site_packages_dir))
    env_dir = os.environ.get("LAMBDA_SITE_PACKAGES_DIR", "").strip()
    if env_dir:
        candidate_paths.append(Path(env_dir))
    candidate_paths.append(Path(sysconfig.get_path("purelib")))
    try:
        candidate_paths.extend([Path(p) for p in site.getsitepackages()])
    except Exception:
        pass
    candidate_paths.extend([
        project_root / ".venv" / "Lib" / "site-packages",
        project_root / ".venv" / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages",
    ])

    site_packages = None
    for cand in candidate_paths:
        if cand.exists() and (cand / "requests").exists():
            site_packages = cand
            break

    if site_packages is None:
        raise RuntimeError("Could not locate pure-Python runtime site-packages containing requests.")

    if verify_pins:
        pins = _load_pinned_lambda_requirements(project_root / "requirements-lambda.txt")
        _verify_staged_dependency_versions(site_packages, pins)

    for pkg_name in DEPENDENCY_PACKAGES:
        pkg_src = site_packages / pkg_name
        if pkg_src.exists() and pkg_src.is_dir():
            shutil.copytree(
                pkg_src,
                stage_dir / pkg_name,
                ignore=shutil.ignore_patterns(*EXCLUDE_PATTERNS),
            )
        elif (site_packages / f"{pkg_name}.py").exists():
            shutil.copy2(site_packages / f"{pkg_name}.py", stage_dir / f"{pkg_name}.py")
        else:
            raise RuntimeError(f"Missing required Lambda dependency '{pkg_name}' in {site_packages}")

    # 4. Create zip archive with deterministic sorted POSIX paths
    if output_zip.exists():
        output_zip.unlink()

    with zipfile.ZipFile(output_zip, "w", zipfile.ZIP_DEFLATED) as zipf:
        for file in sorted(stage_dir.rglob("*")):
            if file.is_file():
                arcname = file.relative_to(stage_dir).as_posix()
                zipf.write(file, arcname)

    # 5. Copy to local Terraform lambda module path (untracked from Git)
    tf_lambda_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(output_zip, tf_target_zip)

    zip_size_kb = output_zip.stat().st_size / 1024.0
    print("Successfully packaged Lambda bundle:")
    print(f" - Dependencies source: {site_packages}")
    print(f" - Staging: {stage_dir}")
    print(f" - Dist: {output_zip} ({zip_size_kb:.1f} KB)")
    print(f" - Terraform local copy: {tf_target_zip}")

    return output_zip


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build Lambda deployment bundle cleanly.")
    parser.add_argument("--site-packages-dir", type=Path, default=None)
    parser.add_argument("--skip-pin-verify", action="store_true")
    args = parser.parse_args()
    build_lambda_bundle(site_packages_dir=args.site_packages_dir, verify_pins=not args.skip_pin_verify)
