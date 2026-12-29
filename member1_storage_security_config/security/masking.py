"""RBAC, ACL simulation, PII masking, and audit logging for CareBridge."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from common.config import PROJECT_ROOT

DEFAULT_AUDIT_LOG = PROJECT_ROOT / "data" / "metadata" / "audit_log.jsonl"
SENSITIVE_COLUMNS = ("full_name", "date_of_birth")

# Least-privilege RBAC / ADLS Gen2 ACL matrix (simulated locally)
ROLE_PERMISSIONS: Dict[str, Dict[str, Any]] = {
    "INGESTION_ROLE": {
        "description": "ADF / Ingestion service principal. Writes to landing & ingestion metadata only.",
        "zones": {
            "landing": {"read": True, "write": True},
            "metadata": {"read": True, "write": True},
            "bronze": {"read": True, "write": True},
            "silver": {"read": False, "write": False},
            "gold": {"read": False, "write": False},
            "quarantine": {"read": False, "write": True},
            "patient_history": {"read": False, "write": False},
        },
        "can_view_pii": False,
    },
    "TRANSFORMATION_ROLE": {
        "description": "Databricks / PySpark job identity. Reads bronze, writes silver/gold/quarantine.",
        "zones": {
            "landing": {"read": True, "write": False},
            "metadata": {"read": True, "write": True},
            "bronze": {"read": True, "write": False},
            "silver": {"read": True, "write": True},
            "gold": {"read": True, "write": True},
            "quarantine": {"read": True, "write": True},
            "patient_history": {"read": True, "write": True},
        },
        "can_view_pii": True,  # Required inside controlled ETL enclave only
    },
    "ANALYTICS_ROLE": {
        "description": "BI / Dashboard / Analyst read-only role. Gold only, PII masked or excluded.",
        "zones": {
            "landing": {"read": False, "write": False},
            "metadata": {"read": True, "write": False},
            "bronze": {"read": False, "write": False},
            "silver": {"read": False, "write": False},
            "gold": {"read": True, "write": False},
            "quarantine": {"read": False, "write": False},
            "patient_history": {"read": False, "write": False},
        },
        "can_view_pii": False,
    },
}


class AccessDeniedError(PermissionError):
    """Raised when a role attempts an unauthorized operation on a lakehouse zone."""


def log_audit_event(
    role: str,
    zone: str,
    action: str,
    resource: str,
    allowed: bool,
    reason: str,
    audit_log: Optional[Path] = None,
) -> Dict[str, Any]:
    target = audit_log or DEFAULT_AUDIT_LOG
    target.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "role": role,
        "zone": zone,
        "action": action,
        "resource": resource,
        "decision": "ALLOW" if allowed else "DENY",
        "reason": reason,
        "enforcement_mode": "LOCAL_RBAC_ACL_SIMULATION",
    }
    with open(target, "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")
    return record


def check_access(
    role: str,
    zone: str,
    action: str = "read",
    resource: str = "",
    audit_log: Optional[Path] = None,
    raise_on_deny: bool = True,
) -> Tuple[bool, str]:
    """Validate whether `role` has `action` permission on `zone`."""
    policy = ROLE_PERMISSIONS.get(role)
    if policy is None:
        reason = f"Unknown role '{role}' denied by default-deny policy."
        log_audit_event(role, zone, action, resource, False, reason, audit_log)
        if raise_on_deny:
            raise AccessDeniedError(reason)
        return False, reason

    zone_perms = policy["zones"].get(zone, {"read": False, "write": False})
    allowed = bool(zone_perms.get(action, False))
    reason = (
        f"Role '{role}' granted {action.upper()} on zone '{zone}'."
        if allowed
        else f"Role '{role}' DENIED {action.upper()} on zone '{zone}' under least-privilege policy."
    )
    log_audit_event(role, zone, action, resource, allowed, reason, audit_log)
    if not allowed and raise_on_deny:
        raise AccessDeniedError(reason)
    return allowed, reason


def _hash_token(value: Any, prefix: str = "MSK") -> str:
    if pd.isna(value) or str(value).strip() == "":
        return f"{prefix}-UNKNOWN"
    digest = hashlib.sha256(str(value).encode("utf-8")).hexdigest()[:8].upper()
    return f"{prefix}-{digest}"


def mask_sensitive_fields(
    df: pd.DataFrame,
    role: str = "ANALYTICS_ROLE",
    drop_pii: bool = False,
) -> pd.DataFrame:
    """Protect PII fields (`full_name`, `date_of_birth`) for non-privileged roles."""
    policy = ROLE_PERMISSIONS.get(role, {})
    if policy.get("can_view_pii", False):
        return df.copy()

    out = df.copy()
    if drop_pii:
        cols_to_drop = [c for c in SENSITIVE_COLUMNS if c in out.columns]
        return out.drop(columns=cols_to_drop)

    if "full_name" in out.columns:
        out["full_name"] = out["full_name"].apply(lambda v: _hash_token(v, "PATNAME"))
    if "date_of_birth" in out.columns:
        out["date_of_birth"] = out["date_of_birth"].apply(
            lambda v: f"{str(v)[:4]}-XX-XX" if pd.notna(v) and len(str(v)) >= 4 else "XXXX-XX-XX"
        )
    return out


def run_security_verification_suite(audit_log: Optional[Path] = None) -> List[Dict[str, Any]]:
    """Execute automated RBAC/ACL access tests and return evidence records."""
    scenarios = [
        ("INGESTION_ROLE", "landing", "write", "data/landing/patients/", True),
        ("INGESTION_ROLE", "patient_history", "write", "data/silver/patient_history/", False),
        ("TRANSFORMATION_ROLE", "bronze", "read", "data/bronze/billing/", True),
        ("TRANSFORMATION_ROLE", "silver", "write", "data/silver/billing/", True),
        ("ANALYTICS_ROLE", "gold", "read", "data/gold/clinic_performance/", True),
        ("ANALYTICS_ROLE", "bronze", "read", "data/bronze/patients/", False),
        ("ANALYTICS_ROLE", "gold", "write", "data/gold/revenue_analytics/", False),
        ("ANALYTICS_ROLE", "patient_history", "read", "data/silver/patient_history/", False),
        ("UNKNOWN_ROLE", "gold", "read", "data/gold/clinic_performance/", False),
    ]
    results = []
    for role, zone, action, resource, expected_allow in scenarios:
        allowed, reason = check_access(
            role=role,
            zone=zone,
            action=action,
            resource=resource,
            audit_log=audit_log,
            raise_on_deny=False,
        )
        results.append(
            {
                "role": role,
                "zone": zone,
                "action": action,
                "resource": resource,
                "expected": "ALLOW" if expected_allow else "DENY",
                "actual": "ALLOW" if allowed else "DENY",
                "status": "PASS" if allowed == expected_allow else "FAIL",
                "reason": reason,
            }
        )
    return results


def load_audit_logs(audit_log: Optional[Path] = None) -> List[Dict[str, Any]]:
    target = audit_log or DEFAULT_AUDIT_LOG
    if not target.exists():
        return []
    entries = []
    with open(target, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                entries.append(json.loads(line))
    return entries
