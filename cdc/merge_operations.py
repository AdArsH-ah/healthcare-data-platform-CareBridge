"""ACID Delta Lake MERGE, Time Travel, and Compaction helpers."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake


def _normalize_df_for_delta(df: pd.DataFrame) -> pd.DataFrame:
    """Keep clean scalar dtypes consistent across Delta Lake versions."""
    out = df.copy()
    for col in out.columns:
        if pd.api.types.is_bool_dtype(out[col]):
            out[col] = out[col].fillna(False).astype(bool)
        elif pd.api.types.is_integer_dtype(out[col]):
            out[col] = pd.to_numeric(out[col], errors="coerce").fillna(0).astype("int64")
        elif pd.api.types.is_float_dtype(out[col]):
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("float64")
        else:
            out[col] = out[col].apply(
                lambda v: None if v is None or (isinstance(v, float) and pd.isna(v)) else str(v)
            )
    return out


def delta_merge_upsert(
    source_df: pd.DataFrame,
    target_path: Path,
    key_columns: List[str],
    order_timestamp_col: Optional[str] = None,
    sequence_col: Optional[str] = None,
    partition_by: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Perform a true ACID Delta Lake MERGE (upsert) with stale-update protection.

    Uses `deltalake.DeltaTable.merge(...)` so every commit produces a real
    Delta transaction log entry under `_delta_log/` supporting Time Travel.
    """
    target_path.mkdir(parents=True, exist_ok=True)
    if source_df.empty:
        return {"inserted": 0, "updated": 0, "ignored_stale": 0, "version": get_delta_version(target_path)}

    src = _normalize_df_for_delta(source_df)
    delta_log = target_path / "_delta_log"

    if not delta_log.exists():
        tbl = pa.Table.from_pandas(src, preserve_index=False)
        write_deltalake(
            str(target_path),
            tbl,
            mode="overwrite",
            partition_by=partition_by if partition_by else None,
        )
        return {
            "mode": "INITIAL_WRITE",
            "inserted": len(src),
            "updated": 0,
            "ignored_stale": 0,
            "total_target_rows": len(src),
            "version": get_delta_version(target_path),
        }

    dt = DeltaTable(str(target_path))
    existing_df = dt.to_pandas()

    # Align incoming schema with target columns (controlled schema evolution for new cols)
    all_cols = list(dict.fromkeys(list(existing_df.columns) + list(src.columns)))
    for col in all_cols:
        if col not in src.columns:
            src[col] = None

    # Pre-filter incoming rows against existing target to prevent stale out-of-order overwrites
    ignored_stale = 0
    if not existing_df.empty and (sequence_col or order_timestamp_col):
        merged_chk = src.merge(
            existing_df[
                key_columns
                + ([sequence_col] if sequence_col and sequence_col in existing_df.columns else [])
                + ([order_timestamp_col] if order_timestamp_col and order_timestamp_col in existing_df.columns else [])
            ],
            on=key_columns,
            how="left",
            suffixes=("", "__tgt"),
        )
        keep_mask = pd.Series(True, index=merged_chk.index)
        tgt_exists = merged_chk.index.isin(merged_chk.dropna(subset=[c for c in [
            f"{sequence_col}__tgt" if sequence_col and f"{sequence_col}__tgt" in merged_chk.columns else None,
            f"{order_timestamp_col}__tgt" if order_timestamp_col and f"{order_timestamp_col}__tgt" in merged_chk.columns else None,
        ] if c]).index)

        if sequence_col and f"{sequence_col}__tgt" in merged_chk.columns:
            s_seq = pd.to_numeric(merged_chk[sequence_col], errors="coerce").fillna(-1)
            t_seq = pd.to_numeric(merged_chk[f"{sequence_col}__tgt"], errors="coerce").fillna(-1)
            if order_timestamp_col and f"{order_timestamp_col}__tgt" in merged_chk.columns:
                s_ts = pd.to_datetime(merged_chk[order_timestamp_col], errors="coerce")
                t_ts = pd.to_datetime(merged_chk[f"{order_timestamp_col}__tgt"], errors="coerce")
                stale = tgt_exists & ((s_seq < t_seq) | ((s_seq == t_seq) & s_ts.notna() & t_ts.notna() & (s_ts < t_ts)))
            else:
                stale = tgt_exists & (s_seq < t_seq)
            keep_mask = ~stale
        elif order_timestamp_col and f"{order_timestamp_col}__tgt" in merged_chk.columns:
            s_ts = pd.to_datetime(merged_chk[order_timestamp_col], errors="coerce")
            t_ts = pd.to_datetime(merged_chk[f"{order_timestamp_col}__tgt"], errors="coerce")
            stale = tgt_exists & s_ts.notna() & t_ts.notna() & (s_ts < t_ts)
            keep_mask = ~stale

        ignored_stale = int((~keep_mask).sum())
        src = src.loc[keep_mask.values].copy()

    if src.empty:
        return {
            "mode": "MERGE_NOOP_ALL_STALE",
            "inserted": 0,
            "updated": 0,
            "ignored_stale": ignored_stale,
            "total_target_rows": len(existing_df),
            "version": get_delta_version(target_path),
        }

    # Ensure source columns match target types cleanly before Delta MERGE
    target_schema = pa.schema(dt.to_pyarrow_dataset().schema)
    src_aligned = src[[f.name for f in target_schema if f.name in src.columns]].copy()
    for f in target_schema:
        if f.name not in src_aligned.columns:
            src_aligned[f.name] = None
    src_aligned = src_aligned[[f.name for f in target_schema]]

    # Build PyArrow table matching exact target schema types
    arrays = []
    for f in target_schema:
        col_series = src_aligned[f.name]
        if pa.types.is_boolean(f.type):
            arr = pa.array(col_series.fillna(False).astype(bool).tolist(), type=f.type)
        elif pa.types.is_integer(f.type):
            arr = pa.array(pd.to_numeric(col_series, errors="coerce").fillna(0).astype("int64").tolist(), type=f.type)
        elif pa.types.is_floating(f.type):
            arr = pa.array(
                [None if pd.isna(x) else float(x) for x in pd.to_numeric(col_series, errors="coerce").tolist()],
                type=f.type,
            )
        else:
            arr = pa.array([None if pd.isna(x) else str(x) for x in col_series.tolist()], type=f.type)
        arrays.append(arr)

    arrow_src = pa.Table.from_arrays(arrays, schema=target_schema)
    predicate = " AND ".join([f"target.{k} = source.{k}" for k in key_columns])

    existing_keys = set(zip(*[existing_df[k].astype(str) for k in key_columns])) if not existing_df.empty else set()
    src_keys = list(zip(*[src_aligned[k].astype(str) for k in key_columns]))
    expected_updates = sum(1 for k in src_keys if k in existing_keys)
    expected_inserts = len(src_keys) - expected_updates

    (
        dt.merge(
            source=arrow_src,
            predicate=predicate,
            source_alias="source",
            target_alias="target",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )

    new_dt = DeltaTable(str(target_path))
    return {
        "mode": "DELTA_MERGE",
        "inserted": expected_inserts,
        "updated": expected_updates,
        "ignored_stale": ignored_stale,
        "total_target_rows": len(new_dt.to_pandas()),
        "version": new_dt.version(),
    }


def write_delta_overwrite(
    df: pd.DataFrame,
    target_path: Path,
    partition_by: Optional[List[str]] = None,
) -> int:
    target_path.mkdir(parents=True, exist_ok=True)
    if df.empty:
        return 0
    clean = _normalize_df_for_delta(df)
    tbl = pa.Table.from_pandas(clean, preserve_index=False)
    write_deltalake(
        str(target_path),
        tbl,
        mode="overwrite",
        schema_mode="overwrite",
        partition_by=partition_by if partition_by else None,
    )
    return len(clean)


def read_delta_table(target_path: Path, version: Optional[int] = None) -> pd.DataFrame:
    if not (target_path / "_delta_log").exists():
        return pd.DataFrame()
    dt = DeltaTable(str(target_path), version=version) if version is not None else DeltaTable(str(target_path))
    return dt.to_pandas()


def get_delta_version(target_path: Path) -> Optional[int]:
    if not (target_path / "_delta_log").exists():
        return None
    return DeltaTable(str(target_path)).version()


def get_delta_history(target_path: Path) -> List[Dict[str, Any]]:
    if not (target_path / "_delta_log").exists():
        return []
    return list(DeltaTable(str(target_path)).history())


def optimize_delta_table(target_path: Path) -> Dict[str, Any]:
    """Run Delta compaction (small-file consolidation) and report before/after file counts."""
    if not (target_path / "_delta_log").exists():
        return {"status": "SKIPPED_NOT_DELTA"}
    dt = DeltaTable(str(target_path))
    files_before = len(dt.file_uris())
    result = dt.optimize.compact()
    dt_after = DeltaTable(str(target_path))
    files_after = len(dt_after.file_uris())
    return {
        "table": str(target_path),
        "files_before": files_before,
        "files_after": files_after,
        "metrics": result,
    }
