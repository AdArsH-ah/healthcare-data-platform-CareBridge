"""CDC sequence & idempotency state manager.

Tracks:
1. Processed event IDs: (entity, business_key, source_sequence) -> prevents duplicate replays.
2. Highest applied sequence per (entity, business_key) -> blocks stale out-of-order updates.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict, Optional, Set, Tuple

from common.config import PROJECT_ROOT

DEFAULT_SEQ_STATE_FILE = PROJECT_ROOT / "data" / "metadata" / "cdc_sequence_state.json"


class SequenceManager:
    def __init__(self, state_file: Optional[Path] = None) -> None:
        self.state_file = state_file or DEFAULT_SEQ_STATE_FILE
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        self._state = self._load()

    def _load(self) -> Dict[str, Any]:
        if not self.state_file.exists():
            return {"max_sequence": {}, "processed_events": []}
        with open(self.state_file, "r", encoding="utf-8") as f:
            raw = f.read().strip()
            return json.loads(raw) if raw else {"max_sequence": {}, "processed_events": []}

    def save(self) -> None:
        tmp = self.state_file.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self._state, f, indent=2, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.state_file)

    @staticmethod
    def _entity_key(entity: str, business_key: str) -> str:
        return f"{entity.strip().lower()}::{business_key.strip().upper()}"

    @staticmethod
    def _event_id(entity: str, business_key: str, source_sequence: int) -> str:
        return f"{entity.strip().lower()}::{business_key.strip().upper()}::{int(source_sequence)}"

    def classify_event(self, entity: str, business_key: str, source_sequence: int) -> str:
        """Return 'APPLY', 'DUPLICATE', or 'OUT_OF_ORDER'."""
        ev_id = self._event_id(entity, business_key, source_sequence)
        processed: Set[str] = set(self._state.get("processed_events", []))
        if ev_id in processed:
            return "DUPLICATE"

        ekey = self._entity_key(entity, business_key)
        max_seq = self._state.get("max_sequence", {}).get(ekey)
        if max_seq is not None and int(source_sequence) <= int(max_seq):
            return "OUT_OF_ORDER"

        return "APPLY"

    def mark_applied(self, entity: str, business_key: str, source_sequence: int) -> None:
        ev_id = self._event_id(entity, business_key, source_sequence)
        ekey = self._entity_key(entity, business_key)
        processed = self._state.setdefault("processed_events", [])
        if ev_id not in processed:
            processed.append(ev_id)
        max_map = self._state.setdefault("max_sequence", {})
        cur = max_map.get(ekey)
        if cur is None or int(source_sequence) > int(cur):
            max_map[ekey] = int(source_sequence)

    def get_max_sequence(self, entity: str, business_key: str) -> Optional[int]:
        return self._state.get("max_sequence", {}).get(self._entity_key(entity, business_key))
