"""Data contracts for atomic generation registration and CAS switching."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class GenerationRecord:
    """Registered index generation bound to segment and tombstone digests."""

    generation_id: int
    config_hash: str
    segment_digest: str
    tombstone_digest: str
    status: str
    parent_generation_id: int | None
    created_at: float
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "config_hash": self.config_hash,
            "segment_digest": self.segment_digest,
            "tombstone_digest": self.tombstone_digest,
            "status": self.status,
            "parent_generation_id": self.parent_generation_id,
            "created_at": self.created_at,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class AtomicSwitchResult:
    """Outcome of an optimistic-lock atomic generation switch attempt."""

    committed: bool
    reason_code: str
    previous_generation_id: int
    active_generation_id: int
    config_hash: str
    expected_lock_version: int
    new_lock_version: int
    view_digest: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
