"""Data contracts for dredge closure tombstones and shore-power outage bitmaps."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class DredgeClosureNotice:
    """Dredge excavation or shore-power outage notice using half-open [start, end)."""

    notice_id: str
    berth_id: str
    closure_type: str
    reason_code: str
    start_epoch: int
    end_epoch: int
    shorepower_offline: tuple[str, ...]
    priority: int = 80

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> DredgeClosureNotice:
        return cls(
            notice_id=str(raw["notice_id"]).strip(),
            berth_id=str(raw["berth_id"]).strip(),
            closure_type=str(raw.get("closure_type", "dredge_excavation")).strip(),
            reason_code=str(raw.get("reason_code", "DREDGE_CLOSURE")).strip(),
            start_epoch=int(raw["start_epoch"]),
            end_epoch=int(raw["end_epoch"]),
            shorepower_offline=tuple(str(x).strip() for x in raw.get("shorepower_offline", [])),
            priority=int(raw.get("priority", 80)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "notice_id": self.notice_id,
            "berth_id": self.berth_id,
            "closure_type": self.closure_type,
            "reason_code": self.reason_code,
            "start_epoch": self.start_epoch,
            "end_epoch": self.end_epoch,
            "shorepower_offline": list(self.shorepower_offline),
            "priority": self.priority,
        }


@dataclass(frozen=True)
class OverlapConflictRecord:
    """Audit record when two closure notices overlap in half-open time [start, end)."""

    berth_id: str
    earlier_notice_id: str
    later_notice_id: str
    overlap_start_epoch: int
    overlap_end_epoch: int
    reason_code: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class TombstoneSnapshot:
    """Generation-scoped tombstone map and shore-power outage masks."""

    generation_id: int
    tombstone_digest: str
    notices_by_berth: dict[str, tuple[DredgeClosureNotice, ...]]
    overlap_conflicts: tuple[OverlapConflictRecord, ...] = field(default_factory=tuple)
    rejected_notices: tuple[dict[str, str], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "tombstone_digest": self.tombstone_digest,
            "notices_by_berth": {
                bid: [n.to_dict() for n in notices]
                for bid, notices in sorted(self.notices_by_berth.items())
            },
            "overlap_conflicts": [c.to_dict() for c in self.overlap_conflicts],
            "rejected_notices": list(self.rejected_notices),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> TombstoneSnapshot:
        notices_by_berth = {
            bid: tuple(DredgeClosureNotice.from_dict(item) for item in items)
            for bid, items in raw.get("notices_by_berth", {}).items()
        }
        overlaps = tuple(
            OverlapConflictRecord(
                berth_id=str(c["berth_id"]),
                earlier_notice_id=str(c["earlier_notice_id"]),
                later_notice_id=str(c["later_notice_id"]),
                overlap_start_epoch=int(c["overlap_start_epoch"]),
                overlap_end_epoch=int(c["overlap_end_epoch"]),
                reason_code=str(c["reason_code"]),
            )
            for c in raw.get("overlap_conflicts", [])
        )
        return cls(
            generation_id=int(raw["generation_id"]),
            tombstone_digest=str(raw["tombstone_digest"]),
            notices_by_berth=notices_by_berth,
            overlap_conflicts=overlaps,
            rejected_notices=tuple(dict(r) for r in raw.get("rejected_notices", [])),
        )


@dataclass(frozen=True)
class TombstoneEvaluation:
    """Evaluation result of a berth against active dredge/shorepower tombstones."""

    berth_id: str
    is_tombstoned: bool
    offline_shorepower: tuple[str, ...]
    matched_notice_ids: tuple[str, ...]
    shorepower_mask_bits: int
    reason_codes: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "berth_id": self.berth_id,
            "is_tombstoned": self.is_tombstoned,
            "offline_shorepower": list(self.offline_shorepower),
            "matched_notice_ids": list(self.matched_notice_ids),
            "shorepower_mask_bits": self.shorepower_mask_bits,
            "reason_codes": list(self.reason_codes),
        }
