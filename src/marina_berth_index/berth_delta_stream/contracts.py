"""Data contracts for berth delta stream ingestion and interval resolution."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class HalfOpenInterval:
    """Half-open berth availability or booking window [start_epoch, end_epoch)."""

    start_epoch: int
    end_epoch: int

    def duration_seconds(self) -> int:
        return max(0, self.end_epoch - self.start_epoch)

    def overlaps(self, other: HalfOpenInterval) -> bool:
        return self.start_epoch < other.end_epoch and other.start_epoch < self.end_epoch

    def touches_or_overlaps(self, other: HalfOpenInterval) -> bool:
        return self.start_epoch <= other.end_epoch and other.start_epoch <= self.end_epoch

    def covers(self, query_start: int, query_end: int) -> bool:
        return self.start_epoch <= query_start and query_end <= self.end_epoch

    def to_dict(self) -> dict[str, int]:
        return {"start_epoch": self.start_epoch, "end_epoch": self.end_epoch}


@dataclass(frozen=True)
class BerthDeltaEvent:
    """Incoming berth capability or availability delta event from harbor feeds."""

    event_id: str
    berth_id: str
    pier: str
    action: str
    source_tier: str
    event_epoch: int
    sequence_no: int
    loa_max_m: float
    beam_max_m: float
    draft_limit_m: float
    shorepower: tuple[str, ...]
    facility_tags: tuple[str, ...]
    availability_intervals: tuple[HalfOpenInterval, ...]
    berth_fee_cny_hr: float

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> BerthDeltaEvent:
        intervals = tuple(
            HalfOpenInterval(
                start_epoch=int(item["start_epoch"]),
                end_epoch=int(item["end_epoch"]),
            )
            for item in raw.get("availability_intervals", [])
        )
        return cls(
            event_id=str(raw["event_id"]).strip(),
            berth_id=str(raw["berth_id"]).strip(),
            pier=str(raw.get("pier", "Unknown-Pier")).strip(),
            action=str(raw.get("action", "UPSERT")).strip().upper(),
            source_tier=str(raw.get("source_tier", "telemetry_sync")).strip(),
            event_epoch=int(raw["event_epoch"]),
            sequence_no=int(raw.get("sequence_no", 0)),
            loa_max_m=float(raw.get("loa_max_m", 0.0)),
            beam_max_m=float(raw.get("beam_max_m", 0.0)),
            draft_limit_m=float(raw.get("draft_limit_m", 0.0)),
            shorepower=tuple(str(sp).strip() for sp in raw.get("shorepower", []) if str(sp).strip()),
            facility_tags=tuple(
                str(tag).strip().lower() for tag in raw.get("facility_tags", []) if str(tag).strip()
            ),
            availability_intervals=intervals,
            berth_fee_cny_hr=float(raw.get("berth_fee_cny_hr", 0.0)),
        )


@dataclass(frozen=True)
class PriorityConflictRecord:
    """Audit record emitted when multiple delta events target the same berth_id."""

    berth_id: str
    winning_event_id: str
    winning_source_tier: str
    winning_priority: int
    superseded_event_id: str
    superseded_source_tier: str
    superseded_priority: int
    reason_code: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ResolvedBerthSpec:
    """Canonical berth specification produced after priority conflict resolution."""

    berth_id: str
    pier: str
    action: str
    winning_event_id: str
    source_tier: str
    priority_score: int
    event_epoch: int
    loa_max_m: float
    beam_max_m: float
    draft_limit_m: float
    shorepower: tuple[str, ...]
    facility_tags: tuple[str, ...]
    availability_intervals: tuple[HalfOpenInterval, ...]
    total_available_seconds: int
    berth_fee_cny_hr: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "berth_id": self.berth_id,
            "pier": self.pier,
            "action": self.action,
            "winning_event_id": self.winning_event_id,
            "source_tier": self.source_tier,
            "priority_score": self.priority_score,
            "event_epoch": self.event_epoch,
            "loa_max_m": self.loa_max_m,
            "beam_max_m": self.beam_max_m,
            "draft_limit_m": self.draft_limit_m,
            "shorepower": list(self.shorepower),
            "facility_tags": list(self.facility_tags),
            "availability_intervals": [iv.to_dict() for iv in self.availability_intervals],
            "total_available_seconds": self.total_available_seconds,
            "berth_fee_cny_hr": self.berth_fee_cny_hr,
        }


@dataclass(frozen=True)
class DeltaIngestionResult:
    """Structured output of ingesting a batch of berth delta events."""

    batch_digest: str
    resolved_berths: dict[str, ResolvedBerthSpec]
    deleted_berth_ids: tuple[str, ...]
    conflicts: tuple[PriorityConflictRecord, ...] = field(default_factory=tuple)
    rejected_events: tuple[dict[str, str], ...] = field(default_factory=tuple)
    merged_adjacent_intervals: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_digest": self.batch_digest,
            "resolved_count": len(self.resolved_berths),
            "deleted_berth_ids": list(self.deleted_berth_ids),
            "resolved_berths": {k: v.to_dict() for k, v in sorted(self.resolved_berths.items())},
            "conflicts": [c.to_dict() for c in self.conflicts],
            "rejected_events": list(self.rejected_events),
            "merged_adjacent_intervals": self.merged_adjacent_intervals,
        }
