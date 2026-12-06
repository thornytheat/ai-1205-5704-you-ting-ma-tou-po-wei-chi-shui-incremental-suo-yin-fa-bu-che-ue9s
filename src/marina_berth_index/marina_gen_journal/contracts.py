"""Data contracts for generation audit journal receipts and reconciliation reports."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class JournalEntryRecord:
    """Immutable journal entry appended on publish, recall, rollback, or eval."""

    receipt_id: str
    generation_id: int
    event_kind: str
    reason_code: str
    payload: dict[str, Any]
    digest: str
    created_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "generation_id": self.generation_id,
            "event_kind": self.event_kind,
            "reason_code": self.reason_code,
            "payload": dict(self.payload),
            "digest": self.digest,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class ReconciliationReport:
    """Four-way consistency check across pointer, snapshots, berth conservation, and journal."""

    verified: bool
    reason_code: str
    active_generation_id: int
    config_hash: str
    total_indexed_berths: int
    tombstoned_berths_count: int
    open_berths_count: int
    journal_entries_count: int
    chain_valid: bool
    checks: dict[str, bool] = field(default_factory=dict)
    discrepancies: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["discrepancies"] = list(self.discrepancies)
        return payload
