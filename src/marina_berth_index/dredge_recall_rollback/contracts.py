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
    order_id: str | None = None


@dataclass(frozen=True)
class DredgeRecallRequest:
    """Emergency dredge silt-surge closure batch that creates a sealed generation."""

    recall_id: str
    affected_berths: tuple[str, ...]
    window_start: int
    window_end: int
    reason: str
    order_id: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> DredgeRecallRequest:
        win = raw.get("closure_window", raw)
        order_id = raw.get("order_id")
        return cls(
            recall_id=str(raw["recall_id"]).strip(),
            affected_berths=tuple(str(b).strip() for b in raw.get("affected_berths", []) if str(b).strip()),
            window_start=int(win["start_epoch"]),
            window_end=int(win["end_epoch"]),
            reason=str(raw.get("reason", "Emergency dredge closure")).strip(),
            order_id=str(order_id).strip() if order_id is not None and str(order_id).strip() else None,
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
    requested_target_generation_id: int | None = None
    unseal_scope: str | None = None
    unseal_scope_reasons: tuple[str, ...] = field(default_factory=tuple)
    lifted_notice_ids: tuple[str, ...] = field(default_factory=tuple)
    preserved_concurrent_berths: tuple[str, ...] = field(default_factory=tuple)
    preserved_concurrent_notices: tuple[str, ...] = field(default_factory=tuple)
    idempotent_order_id: str | None = None
    idempotent_replay: bool = False

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["affected_berths"] = list(self.affected_berths)
        payload["unseal_scope_reasons"] = list(self.unseal_scope_reasons)
        payload["lifted_notice_ids"] = list(self.lifted_notice_ids)
        payload["preserved_concurrent_berths"] = list(self.preserved_concurrent_berths)
        payload["preserved_concurrent_notices"] = list(self.preserved_concurrent_notices)
        return payload
