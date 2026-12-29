"""Atomic watermark state manager.

CRITICAL INVARIANT:
A watermark MUST only advance after the target write/commit succeeds.
Uses atomic temp-file replacement to prevent torn JSON state on crash.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from common.config import PROJECT_ROOT

DEFAULT_WATERMARK_FILE = PROJECT_ROOT / "data" / "metadata" / "watermarks.json"


class WatermarkManager:
    def __init__(self, watermark_file: Optional[Path] = None) -> None:
        self.watermark_file = watermark_file or DEFAULT_WATERMARK_FILE
        self.watermark_file.parent.mkdir(parents=True, exist_ok=True)

    def _read_all(self) -> Dict[str, Dict[str, Any]]:
        if not self.watermark_file.exists():
            return {}
        with open(self.watermark_file, "r", encoding="utf-8") as f:
            content = f.read().strip()
            return json.loads(content) if content else {}

    def _write_all_atomic(self, state: Dict[str, Dict[str, Any]]) -> None:
        tmp_path = self.watermark_file.with_suffix(".json.tmp")
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, self.watermark_file)

    def get_watermark(self, source_name: str) -> Optional[str]:
        state = self._read_all()
        entry = state.get(source_name)
        return entry.get("watermark_value") if entry else None

    def get_all(self) -> Dict[str, Dict[str, Any]]:
        return self._read_all()

    def advance_watermark(
        self,
        source_name: str,
        watermark_value: str,
        watermark_column: str,
        batch_id: str,
        rows_committed: int,
        commit_confirmed: bool = False,
    ) -> Dict[str, Any]:
        if not commit_confirmed:
            raise RuntimeError(
                f"Refusing to advance watermark for '{source_name}' without commit confirmation."
            )
        state = self._read_all()
        previous = state.get(source_name, {}).get("watermark_value")
        entry = {
            "source_name": source_name,
            "watermark_column": watermark_column,
            "previous_watermark": previous,
            "watermark_value": str(watermark_value),
            "last_batch_id": batch_id,
            "rows_committed": int(rows_committed),
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        state[source_name] = entry
        self._write_all_atomic(state)
        return entry

    def set_watermark_raw(self, source_name: str, watermark_value: Optional[str], watermark_column: str = "updated_at") -> None:
        """Test helper for failure-injection recovery verification."""
        state = self._read_all()
        if watermark_value is None:
            state.pop(source_name, None)
        else:
            state[source_name] = {
                "source_name": source_name,
                "watermark_column": watermark_column,
                "previous_watermark": state.get(source_name, {}).get("watermark_value"),
                "watermark_value": str(watermark_value),
                "last_batch_id": "INJECTED_TEST_STATE",
                "rows_committed": 0,
                "updated_at_utc": datetime.now(timezone.utc).isoformat(),
            }
        self._write_all_atomic(state)
