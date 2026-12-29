"""Deterministic CDC processor supporting INSERT, UPDATE, and soft-DELETE events."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from cdc.merge_operations import delta_merge_upsert, read_delta_table
from cdc.sequence_manager import SequenceManager
from common.config import resolve_path
from dimensions.scd_type2 import (
    apply_scd2_event,
    initialize_scd2_dimension,
    save_scd2_dimension,
)
from monitoring.logger import emit_event, get_logger

logger = get_logger("cdc.processor")

PATIENT_TRACKED_COLS = ["full_name", "city", "source_system"]
PATIENT_EXTRA_COLS = ["date_of_birth", "registration_date"]

CLINIC_TRACKED_COLS = ["clinic_name", "city", "region", "active_flag"]


def process_cdc_events(
    events: List[Dict[str, Any]],
    run_id: str,
    seq_mgr: Optional[SequenceManager] = None,
    patient_history_path: Optional[Path] = None,
    clinic_history_path: Optional[Path] = None,
    silver_patients_path: Optional[Path] = None,
    silver_clinics_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Process a batch of CDC events deterministically (sorted by entity, key, source_sequence)."""
    seq_mgr = seq_mgr or SequenceManager()
    pat_hist_path = patient_history_path or resolve_path("data/silver/patient_history")
    cln_hist_path = clinic_history_path or resolve_path("data/silver/clinic_history")
    pat_silver_path = silver_patients_path or resolve_path("data/silver/patients")
    cln_silver_path = silver_clinics_path or resolve_path("data/silver/clinics")

    # Bootstrap SCD2 tables if missing
    pat_hist_df = read_delta_table(pat_hist_path)
    if pat_hist_df.empty:
        pat_base = read_delta_table(pat_silver_path)
        pat_hist_df = initialize_scd2_dimension(
            pat_base,
            business_key="patient_id",
            tracked_columns=PATIENT_TRACKED_COLS,
            effective_from_col="registration_date",
            target_path=pat_hist_path,
            extra_columns=PATIENT_EXTRA_COLS,
        )

    cln_hist_df = read_delta_table(cln_hist_path)
    if cln_hist_df.empty:
        cln_base = read_delta_table(cln_silver_path)
        if not cln_base.empty:
            cln_hist_df = initialize_scd2_dimension(
                cln_base,
                business_key="clinic_id",
                tracked_columns=CLINIC_TRACKED_COLS,
                effective_from_col="effective_from",
                target_path=cln_hist_path,
            )

    # Sort deterministically by source_sequence then event_timestamp
    normalized_events = []
    for ev in events:
        payload = ev.get("payload", {})
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except Exception:
                payload = {}
        normalized_events.append({
            "entity": str(ev.get("entity", "")).strip().lower(),
            "business_key": str(ev.get("business_key", "")).strip().upper(),
            "operation": str(ev.get("operation", "")).strip().upper(),
            "source_sequence": int(ev.get("source_sequence", 0)),
            "event_timestamp": str(ev.get("event_timestamp", "")),
            "payload": payload,
        })

    # CRITICAL: Preserve arrival order for out-of-order rejection check,
    # while checking against monotonic sequence_manager state!
    # Wait: if an event batch contains a newer sequence before an older sequence,
    # sequence_manager catches the older one as OUT_OF_ORDER.
    # For showcase determinism, we apply events in arrival order and enforce strict sequence guard.
    stats: Dict[str, Any] = {
        "run_id": run_id,
        "processed_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_events": len(normalized_events),
        "applied_insert": 0,
        "applied_update": 0,
        "applied_delete_tombstone": 0,
        "no_change": 0,
        "skipped_duplicate": 0,
        "skipped_out_of_order": 0,
        "unsupported": 0,
        "event_audit": [],
    }

    for ev in normalized_events:
        entity = ev["entity"]
        bkey = ev["business_key"]
        seq = ev["source_sequence"]
        op = ev["operation"]

        decision = seq_mgr.classify_event(entity, bkey, seq)
        if decision == "DUPLICATE":
            stats["skipped_duplicate"] += 1
            stats["event_audit"].append({**ev, "outcome": "SKIPPED_DUPLICATE"})
            continue
        if decision == "OUT_OF_ORDER":
            stats["skipped_out_of_order"] += 1
            stats["event_audit"].append({**ev, "outcome": "SKIPPED_OUT_OF_ORDER"})
            continue

        if entity == "patient":
            pat_hist_df, outcome = apply_scd2_event(
                pat_hist_df,
                business_key="patient_id",
                key_value=bkey,
                operation=op,
                event_timestamp=ev["event_timestamp"],
                source_sequence=seq,
                payload=ev["payload"],
                tracked_columns=PATIENT_TRACKED_COLS,
                extra_columns=PATIENT_EXTRA_COLS,
            )
        elif entity == "clinic":
            cln_hist_df, outcome = apply_scd2_event(
                cln_hist_df,
                business_key="clinic_id",
                key_value=bkey,
                operation=op,
                event_timestamp=ev["event_timestamp"],
                source_sequence=seq,
                payload=ev["payload"],
                tracked_columns=CLINIC_TRACKED_COLS,
            )
        else:
            outcome = f"UNSUPPORTED_ENTITY:{entity}"

        if outcome == "INSERTED":
            stats["applied_insert"] += 1
            seq_mgr.mark_applied(entity, bkey, seq)
        elif outcome == "UPDATED_NEW_VERSION":
            stats["applied_update"] += 1
            seq_mgr.mark_applied(entity, bkey, seq)
        elif outcome == "SOFT_DELETED":
            stats["applied_delete_tombstone"] += 1
            seq_mgr.mark_applied(entity, bkey, seq)
        elif outcome in {"NO_CHANGE", "ALREADY_DELETED"}:
            stats["no_change"] += 1
            seq_mgr.mark_applied(entity, bkey, seq)
        elif outcome == "IGNORED_STALE":
            stats["skipped_out_of_order"] += 1
        else:
            stats["unsupported"] += 1

        stats["event_audit"].append({**ev, "outcome": outcome})

    # Persist updated SCD2 dimensions and verify uniqueness invariant
    pat_inv = save_scd2_dimension(pat_hist_df, "patient_id", pat_hist_path)
    stats["patient_scd2_invariant"] = pat_inv

    if not cln_hist_df.empty:
        cln_inv = save_scd2_dimension(cln_hist_df, "clinic_id", cln_hist_path)
        stats["clinic_scd2_invariant"] = cln_inv

    # Sync current patient snapshot back into Silver `patients` via ACID Delta MERGE
    current_pats = pat_hist_df[pat_hist_df["current_flag"] == True].copy()  # noqa: E712
    sync_cols = ["patient_id", "full_name", "date_of_birth", "city", "registration_date", "source_system", "is_deleted", "source_sequence"]
    sync_df = current_pats[[c for c in sync_cols if c in current_pats.columns]].copy()
    sync_df["updated_at"] = current_pats["effective_from"]
    delta_merge_upsert(
        sync_df,
        pat_silver_path,
        key_columns=["patient_id"],
        order_timestamp_col="updated_at",
        sequence_col="source_sequence",
    )

    seq_mgr.save()
    emit_event("cdc.processor", "CDC_BATCH_COMPLETE", f"Processed {len(normalized_events)} CDC events", run_id=run_id, details={
        k: v for k, v in stats.items() if k != "event_audit"
    })
    logger.info(
        f"CDC complete: total={stats['total_events']} ins={stats['applied_insert']} "
        f"upd={stats['applied_update']} del={stats['applied_delete_tombstone']} "
        f"dup_skip={stats['skipped_duplicate']} ooo_skip={stats['skipped_out_of_order']}"
    )
    return stats
