"""Schema contract enforcement, alias standardisation, and drift detection."""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

import pandas as pd


def standardize_column_names(
    df: pd.DataFrame,
    schema_contract: Dict[str, Any],
) -> Tuple[pd.DataFrame, List[Dict[str, str]]]:
    """Normalize column casing/whitespace and map known clinic aliases to canonical names."""
    out = df.copy()
    aliases = {k.lower().strip(): v for k, v in schema_contract.get("column_aliases", {}).items()}
    renames: List[Dict[str, str]] = []
    new_cols = {}
    for col in out.columns:
        clean = str(col).strip().lower().replace(" ", "_").replace("-", "_")
        if clean.startswith("_"):
            # Preserve internal lineage metadata columns
            new_cols[col] = col
            continue
        canonical = aliases.get(clean, clean)
        if canonical != col:
            renames.append({"original": col, "canonical": canonical, "via_alias": clean in aliases})
        new_cols[col] = canonical
    out = out.rename(columns=new_cols)
    return out, renames


def _check_type_compatibility(series: pd.Series, expected_type: str) -> float:
    """Return ratio of non-null values matching the expected logical type."""
    non_null = series.dropna()
    non_null = non_null[non_null.astype(str).str.strip() != ""]
    if len(non_null) == 0:
        return 1.0
    t = expected_type.lower()
    if t in {"string", "object"}:
        return 1.0
    if t in {"int", "integer"}:
        parsed = pd.to_numeric(non_null, errors="coerce")
        return float((parsed.notna() & (parsed % 1 == 0)).mean())
    if t in {"float", "double", "decimal"}:
        parsed = pd.to_numeric(non_null, errors="coerce")
        return float(parsed.notna().mean())
    if t in {"date", "timestamp", "datetime"}:
        parsed = pd.to_datetime(non_null, errors="coerce")
        return float(parsed.notna().mean())
    if t in {"boolean", "bool"}:
        valid = {"true", "false", "1", "0", "yes", "no", "y", "n"}
        return float(non_null.astype(str).str.strip().str.lower().isin(valid).mean())
    return 1.0


def detect_schema_drift(
    df: pd.DataFrame,
    schema_contract: Dict[str, Any],
    min_type_match_ratio: float = 0.85,
) -> Dict[str, Any]:
    """Compare incoming DataFrame against its canonical JSON schema contract."""
    expected_cols = set(schema_contract.get("columns", {}).keys())
    required_cols = set(schema_contract.get("required_columns", []))
    actual_cols = {c for c in df.columns if not str(c).startswith("_")}

    missing_required = sorted(required_cols - actual_cols)
    unexpected_columns = sorted(actual_cols - expected_cols)
    type_mismatches = []

    for col, spec in schema_contract.get("columns", {}).items():
        if col not in df.columns:
            continue
        expected_type = spec.get("type", "string")
        ratio = _check_type_compatibility(df[col], expected_type)
        if ratio < min_type_match_ratio:
            type_mismatches.append({
                "column": col,
                "expected_type": expected_type,
                "valid_ratio": round(ratio, 4),
            })

    drift_detected = bool(missing_required or unexpected_columns or type_mismatches)
    severity = "CRITICAL" if (missing_required or type_mismatches) else ("WARNING" if unexpected_columns else "NONE")

    return {
        "entity": schema_contract.get("entity"),
        "schema_version": schema_contract.get("version"),
        "drift_detected": drift_detected,
        "severity": severity,
        "missing_required_columns": missing_required,
        "unexpected_columns": unexpected_columns,
        "type_mismatches": type_mismatches,
        "action": (
            "QUARANTINE_OR_HALT" if severity == "CRITICAL"
            else ("EVOLVE_AND_ALLOW" if severity == "WARNING" else "NO_DRIFT")
        ),
    }
