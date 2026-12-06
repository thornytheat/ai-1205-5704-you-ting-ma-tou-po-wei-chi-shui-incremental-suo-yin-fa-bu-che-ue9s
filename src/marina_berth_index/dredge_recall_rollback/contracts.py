"""Data contracts for dredge closure recalls and generation rollback receipts."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class RollbackRequest:
    """Request to revert active berth index generation back to a verified generation."""

    target_generation_id: int
    reason: str
    expected_lock_version: int | None = None
    operator_id: str = "harbor_control"


@dataclass(frozen=True)
class DredgeRecallRequest:
    """Emergency dredge silt-surge closure batch that creates a sealed generation."""

    recall_id: str
    affected_berths: tuple[str, ...]
    window_start: int
    window_end: int
    reason: str

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> DredgeRecallRequest:
        win = raw.get("closure_window", raw)
        return cls(
            recall_id=str(raw["recall_id"]).strip(),
            affected_berths=tuple(str(b).strip() for b in raw.get("affected_berths", []) if str(b).strip()),
            window_start=int(win["start_epoch"]),
            window_end=int(win["end_epoch"]),
            reason=str(raw.get("reason", "Emergency dredge closure")).strip(),
        )


@dataclass(frozen=True)
class RollbackReceipt:
    """Signed rollback or emergency recall execution credential."""

    receipt_id: str
    operation_kind: str
    committed: bool
    reason_code: str
    from_generation_id: int
    to_generation_id: int
    config_hash: str
    segment_digest: str
    tombstone_digest: str
    lock_version: int
    operator_id: str
    reason: str
    receipt_digest: str
    affected_berths: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["affected_berths"] = list(self.affected_berths)
        return payload
