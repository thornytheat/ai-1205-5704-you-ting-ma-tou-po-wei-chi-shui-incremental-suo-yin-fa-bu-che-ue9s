"""Chained SQLite WAL receipt ledger and four-way generation reconciliation."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from ..core.harbor_wal import (
    HarborWalStore,
    ReasonCode,
    atomic_write_json,
    compute_digest,
)
from .contracts import JournalEntryRecord, ReconciliationReport


class ReceiptLedger:
    """Append-only chained audit ledger backed by SQLite WAL and atomic JSON export."""

    def __init__(self, store: HarborWalStore, export_dir: Path | None = None) -> None:
        self._store = store
        self._export_dir = export_dir or store.db_path.parent

    def _latest_digest(self) -> str:
        with self._store.connect() as conn:
            row = conn.execute(
                "SELECT digest FROM harbor_journal_entries ORDER BY seq_id DESC LIMIT 1;"
            ).fetchone()
        return str(row["digest"]) if row is not None else "GENESIS"

    def append_receipt(
        self,
        receipt_id: str,
        generation_id: int,
        event_kind: str,
        reason_code: str,
        payload: dict[str, Any],
    ) -> JournalEntryRecord:
        """Append a chained receipt entry and sync atomic JSON ledger snapshot."""
        now = time.time()
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                prev_row = conn.execute(
                    "SELECT digest FROM harbor_journal_entries ORDER BY seq_id DESC LIMIT 1;"
                ).fetchone()
                prev_digest = str(prev_row["digest"]) if prev_row is not None else "GENESIS"
                chained_payload = {
                    **payload,
                    "prev_digest": prev_digest,
                }
                entry_digest = compute_digest(
                    {
                        "receipt_id": receipt_id,
                        "generation_id": generation_id,
                        "event_kind": event_kind,
                        "reason_code": reason_code,
                        "payload": chained_payload,
                    }
                )
                encoded = json.dumps(chained_payload, sort_keys=True, ensure_ascii=False)
                conn.execute(
                    """
                    INSERT OR IGNORE INTO harbor_journal_entries
                    (receipt_id, generation_id, event_kind, reason_code, payload_json, digest, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?);
                    """,
                    (receipt_id, generation_id, event_kind, reason_code, encoded, entry_digest, now),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

        entry = JournalEntryRecord(
            receipt_id=receipt_id,
            generation_id=generation_id,
            event_kind=event_kind,
            reason_code=reason_code,
            payload=chained_payload,
            digest=entry_digest,
            created_at=now,
        )
        self.export_ledger_json()
        return entry

    def list_entries(self, limit: int = 100) -> list[JournalEntryRecord]:
        with self._store.connect() as conn:
            rows = conn.execute(
                """
                SELECT receipt_id, generation_id, event_kind, reason_code,
                       payload_json, digest, created_at
                FROM harbor_journal_entries
                ORDER BY seq_id ASC
                LIMIT ?;
                """,
                (max(1, limit),),
            ).fetchall()
        return [
            JournalEntryRecord(
                receipt_id=str(row["receipt_id"]),
                generation_id=int(row["generation_id"]),
                event_kind=str(row["event_kind"]),
                reason_code=str(row["reason_code"]),
                payload=json.loads(str(row["payload_json"])),
                digest=str(row["digest"]),
                created_at=float(row["created_at"]),
            )
            for row in rows
        ]

    def verify_chain(self) -> tuple[bool, list[str]]:
        """Verify cryptographic prev_digest links across all stored journal entries."""
        entries = self.list_entries(limit=10000)
        errors: list[str] = []
        expected_prev = "GENESIS"
        for idx, entry in enumerate(entries):
            actual_prev = entry.payload.get("prev_digest")
            if actual_prev != expected_prev:
                errors.append(
                    f"chain_break_at_{idx}: expected prev_digest={expected_prev}, got={actual_prev}"
                )
            recomputed = compute_digest(
                {
                    "receipt_id": entry.receipt_id,
                    "generation_id": entry.generation_id,
                    "event_kind": entry.event_kind,
                    "reason_code": entry.reason_code,
                    "payload": entry.payload,
                }
            )
            if recomputed != entry.digest:
                errors.append(f"digest_mismatch_at_{entry.receipt_id}")
            expected_prev = entry.digest
        return len(errors) == 0, errors

    def export_ledger_json(self) -> Path:
        entries = self.list_entries(limit=10000)
        chain_ok, _ = self.verify_chain()
        payload = {
            "entry_count": len(entries),
            "chain_valid": chain_ok,
            "latest_digest": entries[-1].digest if entries else "GENESIS",
            "entries": [e.to_dict() for e in entries],
        }
        return atomic_write_json(self._export_dir / "generation_journal_ledger.json", payload)

    def reconcile_active_generation(
        self,
        total_indexed_berths: int,
        tombstoned_berths_count: int,
        open_berths_count: int,
    ) -> ReconciliationReport:
        """Perform 4-way reconciliation across active pointer, generation record, snapshots, and journal."""
        ptr = self._store.read_active_pointer()
        gen_id = ptr.active_generation_id
        discrepancies: list[str] = []

        with self._store.connect() as conn:
            gen_row = conn.execute(
                """
                SELECT generation_id, config_hash, segment_digest, tombstone_digest, status
                FROM harbor_generations WHERE generation_id = ?;
                """,
                (gen_id,),
            ).fetchone()
            seg_row = conn.execute(
                "SELECT config_hash, digest FROM harbor_segment_snapshots WHERE generation_id = ?;",
                (gen_id,),
            ).fetchone()
            tomb_row = conn.execute(
                "SELECT digest FROM harbor_tombstone_snapshots WHERE generation_id = ?;",
                (gen_id,),
            ).fetchone()

        pointer_valid = (
            gen_id > 0
            and gen_row is not None
            and str(gen_row["status"]) == "ACTIVE"
            and str(gen_row["config_hash"]) == ptr.config_hash
        )
        if not pointer_valid:
            discrepancies.append("ACTIVE_POINTER_OR_GENERATION_STATUS_MISMATCH")

        snapshots_valid = (
            gen_row is not None
            and seg_row is not None
            and tomb_row is not None
            and str(seg_row["digest"]) == str(gen_row["segment_digest"])
            and str(tomb_row["digest"]) == str(gen_row["tombstone_digest"])
        )
        if not snapshots_valid:
            discrepancies.append("SNAPSHOT_DIGEST_MISMATCH")

        berth_conservation = (total_indexed_berths - tombstoned_berths_count) == open_berths_count
        if not berth_conservation:
            discrepancies.append(
                f"BERTH_CONSERVATION_MISMATCH:{total_indexed_berths}-{tombstoned_berths_count}!={open_berths_count}"
            )

        chain_valid, chain_errs = self.verify_chain()
        if not chain_valid:
            discrepancies.extend(chain_errs)

        entries = self.list_entries(limit=10000)
        checks = {
            "pointer_consistent": pointer_valid,
            "snapshots_consistent": snapshots_valid,
            "berth_conservation": berth_conservation,
            "journal_chain_valid": chain_valid,
        }
        verified = all(checks.values())
        return ReconciliationReport(
            verified=verified,
            reason_code=ReasonCode.RECONCILE_VERIFIED if verified else ReasonCode.RECONCILE_MISMATCH,
            active_generation_id=gen_id,
            config_hash=ptr.config_hash,
            total_indexed_berths=total_indexed_berths,
            tombstoned_berths_count=tombstoned_berths_count,
            open_berths_count=open_berths_count,
            journal_entries_count=len(entries),
            chain_valid=chain_valid,
            checks=checks,
            discrepancies=tuple(discrepancies),
        )
