"""Ingestion batch ledger tracking source files, checksums, counts, and status."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from common.config import PROJECT_ROOT

DEFAULT_LEDGER_FILE = PROJECT_ROOT / "data" / "metadata" / "ingestion_ledger.jsonl"


def compute_checksum(file_path: Path, algorithm: str = "sha256") -> str:
    h = hashlib.new(algorithm)
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


class IngestionLedger:
    def __init__(self, ledger_file: Optional[Path] = None) -> None:
        self.ledger_file = ledger_file or DEFAULT_LEDGER_FILE
        self.ledger_file.parent.mkdir(parents=True, exist_ok=True)

    def append(self, entry: Dict[str, Any]) -> Dict[str, Any]:
        payload = {
            "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
            **entry,
        }
        with open(self.ledger_file, "a", encoding="utf-8") as f:
            f.write(json.dumps(payload, default=str) + "\n")
        return payload

    def read_all(self) -> List[Dict[str, Any]]:
        if not self.ledger_file.exists():
            return []
        rows = []
        with open(self.ledger_file, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
        return rows

    def get_committed_checksums(self, source_name: str) -> Set[str]:
        return {
            r["file_checksum"]
            for r in self.read_all()
            if r.get("source_name") == source_name
            and r.get("status") == "SUCCEEDED"
            and r.get("file_checksum")
        }

    def get_committed_keys_from_target(self, target_dir: Path) -> Set[str]:
        """Used during watermark-failure reconciliation to find already-loaded batch checksums."""
        return {
            r["batch_id"]
            for r in self.read_all()
            if r.get("target_path") == str(target_dir)
            and r.get("status") == "SUCCEEDED"
        }
