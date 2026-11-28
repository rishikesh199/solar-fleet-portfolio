"""Unit tests verifying all Glue jobs have valid imports and syntax (DEF-01, DEF-02, DEF-03, DEF-04)."""
import importlib
import inspect
import pytest


GLUE_MODULES = [
    "glue.bronze.01_bronze_pvdaq",
    "glue.bronze.02_bronze_nsrdb",
    "glue.bronze.03_bronze_nasa_power",
    "glue.bronze.04_bronze_eia",
    "glue.silver.05_silver_standardize",
    "glue.silver.06_silver_deduplicate",
    "glue.silver.07_silver_enrich",
    "glue.gold.08_gold_dimensions",
    "glue.gold.09_gold_generation",
    "glue.gold.10_gold_energy_loss",
    "glue.gold.11_gold_daily_metrics",
    "glue.gold.12_publish_redshift",
    "glue.dq.dq_runner",
]


@pytest.mark.parametrize("mod_name", GLUE_MODULES)
def test_glue_job_import(mod_name):
    """Ensure all Glue job scripts can be cleanly imported without ModuleNotFoundError or syntax errors."""
    mod = importlib.import_module(mod_name)
    assert mod is not None
    assert hasattr(mod, "main")


def test_no_bad_imports_in_gold():
    """Verify DEF-03 and DEF-04: no relative utils imports and get_secret is from glue.utils.secrets."""
    mod_dim = importlib.import_module("glue.gold.08_gold_dimensions")
    mod_loss = importlib.import_module("glue.gold.10_gold_energy_loss")
    mod_redshift = importlib.import_module("glue.gold.12_publish_redshift")

    # Verify 08_gold_dimensions uses proper imports
    src_dim = inspect.getsource(mod_dim)
    assert "from utils.scd2" not in src_dim
    assert "from glue.utils.scd2" in src_dim

    # Verify 10_gold_energy_loss uses proper imports
    src_loss = inspect.getsource(mod_loss)
    assert "from utils.audit" not in src_loss
    assert "from glue.utils.audit" in src_loss

    # Verify 12_publish_redshift imports get_secret from glue.utils.secrets
    src_redshift = inspect.getsource(mod_redshift)
    assert "from glue.utils.config import get_secret" not in src_redshift
    assert "from glue.utils.secrets import get_secret" in src_redshift
