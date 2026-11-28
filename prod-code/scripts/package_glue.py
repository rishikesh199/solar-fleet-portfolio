"""Package Glue shared library zip (dist/glue_package.zip) and flat job entrypoint scripts (dist/glue_scripts/).

Ensures S3 keys staged by CD match Terraform aws_glue_job script_location and --extra-py-files:
  - s3://<bucket>/scripts/glue/<job_name>.py
  - s3://<bucket>/scripts/glue/glue_package.zip
"""
from __future__ import annotations

import shutil
import zipfile
from pathlib import Path

GLUE_SCRIPT_S3_MAPPING = {
    "glue/bronze/01_bronze_pvdaq.py": "scripts/glue/01_bronze_pvdaq.py",
    "glue/bronze/02_bronze_nsrdb.py": "scripts/glue/02_bronze_nsrdb.py",
    "glue/bronze/03_bronze_nasa_power.py": "scripts/glue/03_bronze_nasa_power.py",
    "glue/bronze/04_bronze_eia.py": "scripts/glue/04_bronze_eia.py",
    "glue/silver/05_silver_standardize.py": "scripts/glue/05_silver_standardize.py",
    "glue/silver/06_silver_deduplicate.py": "scripts/glue/06_silver_deduplicate.py",
    "glue/silver/07_silver_enrich.py": "scripts/glue/07_silver_enrich.py",
    "glue/gold/08_gold_dimensions.py": "scripts/glue/08_gold_dimensions.py",
    "glue/gold/09_gold_generation.py": "scripts/glue/09_gold_generation.py",
    "glue/gold/10_gold_energy_loss.py": "scripts/glue/10_gold_energy_loss.py",
    "glue/gold/11_gold_daily_metrics.py": "scripts/glue/11_gold_daily_metrics.py",
    "glue/gold/12_publish_redshift.py": "scripts/glue/12_publish_redshift.py",
    "glue/dq/dq_runner.py": "scripts/glue/dq_runner.py",
    "glue/maintenance.py": "scripts/glue/maintenance.py",
}

EXCLUDED_PARTS = {"__pycache__", ".pytest_cache", ".git", ".venv"}


def build_glue_artifacts(project_root: Path | None = None) -> tuple[Path, Path]:
    """Build dist/glue_package.zip, dist/glue_package_canary.zip, and stage flat dist/glue_scripts/*.py entrypoints."""
    root = project_root or Path(__file__).resolve().parent.parent
    dist_dir = root / "dist"
    scripts_stage = dist_dir / "glue_scripts"
    output_zip = dist_dir / "glue_package.zip"
    canary_zip = dist_dir / "glue_package_canary.zip"
    glue_dir = root / "glue"

    dist_dir.mkdir(parents=True, exist_ok=True)
    if scripts_stage.exists():
        shutil.rmtree(scripts_stage)
    scripts_stage.mkdir(parents=True, exist_ok=True)

    # 1. Copy flat entrypoint scripts matching Terraform scripts/glue/<job>.py
    for src_rel, s3_key in GLUE_SCRIPT_S3_MAPPING.items():
        src_path = root / src_rel
        if not src_path.exists():
            raise FileNotFoundError(f"Missing Glue job entrypoint script: {src_path}")
        dest_name = Path(s3_key).name
        shutil.copy2(src_path, scripts_stage / dest_name)

    # 2. Package Python library modules under glue/ into dist/glue_package.zip and dist/glue_package_canary.zip
    if output_zip.exists():
        output_zip.unlink()
    if canary_zip.exists():
        canary_zip.unlink()

    with zipfile.ZipFile(output_zip, "w", zipfile.ZIP_DEFLATED) as zf:
        for file_path in sorted(glue_dir.rglob("*.py")):
            if any(part in EXCLUDED_PARTS for part in file_path.parts):
                continue
            arcname = file_path.relative_to(root).as_posix()
            zf.write(file_path, arcname)

    # Keep the Terraform-referenced canary bundle identical to the patched Glue package
    shutil.copy2(output_zip, canary_zip)

    return output_zip, scripts_stage


if __name__ == "__main__":
    zip_path, stage_dir = build_glue_artifacts()
    canary_path = zip_path.parent / "glue_package_canary.zip"
    print(f"Packaged Glue bundle: {zip_path} ({zip_path.stat().st_size / 1024:.1f} KB)")
    print(f"Packaged Canary Glue bundle: {canary_path} ({canary_path.stat().st_size / 1024:.1f} KB)")
    print(f"Staged {len(list(stage_dir.glob('*.py')))} flat Glue entrypoints in {stage_dir}")
