"""Schema validation and evolution tracking utilities.

Provides mechanisms to load schema definitions, compare incoming DataFrames
against expected schemas, detect breaking changes, and log evolution.
"""
import logging
import yaml
import hashlib
from dataclasses import dataclass
from typing import Dict, List, Any, Optional

try:
    from pyspark.sql import DataFrame
    from pyspark.sql.types import StructType, DataType
    HAS_PYSPARK = True
except ImportError:
    DataFrame = Any
    StructType = Any
    DataType = Any
    HAS_PYSPARK = False

logger = logging.getLogger(__name__)

@dataclass
class SchemaChange:
    change_type: str  # ADDED, REMOVED, TYPE_CHANGED
    column_name: str
    old_type: str
    new_type: str
    severity: str     # INFO, WARNING, CRITICAL

def load_schema_from_yaml(path: str) -> Dict[str, Any]:
    """Load schema definition from a YAML configuration file."""
    try:
        with open(path, 'r') as f:
            schema_def = yaml.safe_load(f)
        return schema_def
    except Exception as e:
        logger.error(f"Failed to load schema from {path}: {e}")
        raise

def compare_dict_schemas(current_fields: Dict[str, str], incoming_fields: Dict[str, str]) -> List[SchemaChange]:
    """Compare two schema field dictionaries {name: type_str}."""
    changes = []
    for name, incoming_type in incoming_fields.items():
        if name not in current_fields:
            changes.append(SchemaChange(
                change_type="ADDED",
                column_name=name,
                old_type="NONE",
                new_type=incoming_type,
                severity="INFO"
            ))
        elif current_fields[name].lower() != incoming_type.lower():
            changes.append(SchemaChange(
                change_type="TYPE_CHANGED",
                column_name=name,
                old_type=current_fields[name],
                new_type=incoming_type,
                severity="CRITICAL"
            ))

    for name, current_type in current_fields.items():
        if name not in incoming_fields:
            changes.append(SchemaChange(
                change_type="REMOVED",
                column_name=name,
                old_type=current_type,
                new_type="NONE",
                severity="WARNING"
            ))

    return changes

def compare_schemas(current: Any, incoming: Any) -> List[SchemaChange]:
    """
    Compare an incoming schema against current schema.
    Supports either PySpark StructType or Dict[str, str].
    """
    if isinstance(current, dict) and isinstance(incoming, dict):
        return compare_dict_schemas(current, incoming)
        
    if HAS_PYSPARK and hasattr(current, "fields") and hasattr(incoming, "fields"):
        current_fields = {f.name: f.dataType.simpleString() for f in current.fields}
        incoming_fields = {f.name: f.dataType.simpleString() for f in incoming.fields}
        return compare_dict_schemas(current_fields, incoming_fields)

    raise ValueError("Schemas must be either PySpark StructType or dictionaries")

def validate_dataframe_schema(df: Any, expected_fields: Dict[str, str]) -> List[str]:
    """
    Validate that a DataFrame contains the expected fields with compatible types.
    """
    if not HAS_PYSPARK or not hasattr(df, "schema"):
        raise RuntimeError("PySpark DataFrame required for validate_dataframe_schema")
        
    violations = []
    df_fields = {f.name: f.dataType.simpleString() for f in df.schema.fields}

    for expected_name, expected_type in expected_fields.items():
        if expected_name not in df_fields:
            violations.append(f"Missing required column: {expected_name}")
        else:
            actual_type = df_fields[expected_name]
            if actual_type != expected_type and not (expected_type == 'double' and actual_type in ('int', 'long', 'float')):
                violations.append(f"Type mismatch for {expected_name}: expected {expected_type}, got {actual_type}")

    return violations

def detect_schema_version(column_names: List[str]) -> str:
    """Detect schema version hash from column list."""
    sorted_cols = sorted(column_names)
    signature = "|".join(sorted_cols)
    version_hash = hashlib.md5(signature.encode('utf-8'), usedforsecurity=False).hexdigest()[:8]
    return f"v_{version_hash}"

@dataclass
class SchemaEvaluationResult:
    """Detailed result of schema evolution analysis and policy enforcement."""
    decision: str  # ACCEPT, ACCEPT_WITH_EVOLUTION, QUARANTINE_RECORDS, REJECT_BATCH
    layer: str     # BRONZE, SILVER, GOLD
    schema_version: str
    changes: List[SchemaChange]
    breaking_reasons: List[str]
    snapshot_hash: str
    is_backward_compatible: bool


# Approved numeric type widening rules (source_type -> set of allowed target types)
APPROVED_TYPE_WIDENING = {
    'int': {'integer', 'long', 'bigint', 'double', 'float', 'decimal'},
    'integer': {'long', 'bigint', 'double', 'float', 'decimal'},
    'long': {'bigint', 'double', 'decimal'},
    'bigint': {'double', 'decimal'},
    'float': {'double', 'decimal'},
    'short': {'int', 'integer', 'long', 'bigint', 'double'},
    'byte': {'short', 'int', 'integer', 'long', 'bigint'}
}


def is_compatible_type_widening(old_type: str, new_type: str) -> bool:
    """Check if type conversion represents an approved, lossless widening."""
    old_clean = old_type.lower().split('(')[0].strip()
    new_clean = new_type.lower().split('(')[0].strip()
    if old_clean == new_clean:
        return True
    return new_clean in APPROVED_TYPE_WIDENING.get(old_clean, set())


def evaluate_schema_evolution(
    layer: str,
    current_fields: Dict[str, str],
    incoming_fields: Dict[str, str],
    business_keys: Optional[List[str]] = None
) -> SchemaEvaluationResult:
    """
    Evaluate incoming schema against layer-specific schema evolution policies.
    
    Layer Policies:
    - BRONZE: Allows additive optional columns; preserves raw telemetry; quarantines on missing business keys.
    - SILVER: Enforces normalized types and approved type widening; forbids column removals; quarantines breaking types.
    - GOLD: Strictly immutable serving schema; forbids column removals or type modifications; allows backward-compatible additive nullable attributes only.
    """
    layer_norm = layer.upper()
    keys = business_keys or []
    changes = compare_dict_schemas(current_fields, incoming_fields)
    breaking_reasons = []

    # 1. Business key integrity check across ALL layers
    for bk in keys:
        if bk not in incoming_fields:
            breaking_reasons.append(f"Missing mandatory business key: '{bk}'")
        elif current_fields and bk in current_fields and incoming_fields[bk].lower() != current_fields[bk].lower():
            breaking_reasons.append(f"Incompatible type change on business key '{bk}': {current_fields[bk]} -> {incoming_fields[bk]}")

    # 2. Layer-specific policy rules
    for change in changes:
        if change.change_type == "REMOVED":
            if layer_norm in ("SILVER", "GOLD"):
                breaking_reasons.append(f"Column removal forbidden in {layer_norm} layer: '{change.column_name}'")
            else:
                logger.warning(f"Bronze layer noticed column removal: '{change.column_name}'")

        elif change.change_type == "TYPE_CHANGED":
            if is_compatible_type_widening(change.old_type, change.new_type):
                change.severity = "INFO" if layer_norm == "BRONZE" else "WARNING"
                logger.info(f"Approved type widening for '{change.column_name}': {change.old_type} -> {change.new_type}")
            else:
                change.severity = "CRITICAL"
                breaking_reasons.append(
                    f"Incompatible type change for '{change.column_name}': {change.old_type} -> {change.new_type} in {layer_norm}"
                )

    # 3. Decision determination
    sorted_cols = sorted(incoming_fields.keys())
    snapshot_hash = hashlib.sha256("|".join(sorted_cols).encode('utf-8')).hexdigest()[:12]
    schema_version = f"{layer_norm.lower()}_v_{snapshot_hash}"

    if breaking_reasons:
        decision = "REJECT_BATCH" if layer_norm == "GOLD" else "QUARANTINE_RECORDS"
        is_compat = False
    elif any(c.change_type == "ADDED" for c in changes) or any(c.change_type == "TYPE_CHANGED" for c in changes):
        decision = "ACCEPT_WITH_EVOLUTION"
        is_compat = True
    else:
        decision = "ACCEPT"
        is_compat = True

    return SchemaEvaluationResult(
        decision=decision,
        layer=layer_norm,
        schema_version=schema_version,
        changes=changes,
        breaking_reasons=breaking_reasons,
        snapshot_hash=snapshot_hash,
        is_backward_compatible=is_compat
    )


def alert_on_breaking_changes(changes: List[SchemaChange]):
    """Raise an exception if any breaking (CRITICAL) schema changes are detected."""
    breaking_changes = [c for c in changes if c.severity == "CRITICAL"]
    if breaking_changes:
        details = ", ".join([f"{c.column_name} ({c.old_type}->{c.new_type})" for c in breaking_changes])
        raise ValueError(f"Breaking schema changes detected: {details}")

