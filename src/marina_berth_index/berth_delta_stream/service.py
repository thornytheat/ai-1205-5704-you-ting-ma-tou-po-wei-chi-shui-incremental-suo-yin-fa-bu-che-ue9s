"""Public facade service for M1 berth delta stream ingestion."""

from __future__ import annotations

from typing import Any, Iterable

from .contracts import BerthDeltaEvent, DeltaIngestionResult, HalfOpenInterval
from .delta_ingestor import (
    DEFAULT_SOURCE_PRIORITY,
    interval_union_duration,
    merge_half_open_intervals,
    resolve_berth_delta_batch,
)


class BerthDeltaStreamService:
    """Ingest, validate, and resolve marina berth capability & availability deltas."""

    def __init__(self, source_priority: dict[str, int] | None = None) -> None:
        self._source_priority = dict(source_priority or DEFAULT_SOURCE_PRIORITY)

    @property
    def source_priority(self) -> dict[str, int]:
        return dict(self._source_priority)

    def ingest_raw_dicts(self, raw_events: Iterable[dict[str, Any]]) -> DeltaIngestionResult:
        """Parse raw event dictionaries and resolve into canonical berth specifications."""
        parsed: list[BerthDeltaEvent] = []
        pre_rejected: list[dict[str, str]] = []
        for idx, item in enumerate(raw_events):
            try:
                parsed.append(BerthDeltaEvent.from_dict(item))
            except (KeyError, TypeError, ValueError) as exc:
                pre_rejected.append(
                    {
                        "event_id": str(item.get("event_id", f"ROW-{idx}")),
                        "berth_id": str(item.get("berth_id", "")),
                        "reason_code": f"MALFORMED_EVENT:{type(exc).__name__}",
                    }
                )
        result = resolve_berth_delta_batch(parsed, source_priority=self._source_priority)
        if not pre_rejected:
            return result
        combined_rejected = tuple(pre_rejected) + result.rejected_events
        return DeltaIngestionResult(
            batch_digest=result.batch_digest,
            resolved_berths=result.resolved_berths,
            deleted_berth_ids=result.deleted_berth_ids,
            conflicts=result.conflicts,
            rejected_events=combined_rejected,
            merged_adjacent_intervals=result.merged_adjacent_intervals,
        )

    def ingest_events(self, events: Iterable[BerthDeltaEvent]) -> DeltaIngestionResult:
        """Resolve typed BerthDeltaEvent objects directly."""
        return resolve_berth_delta_batch(events, source_priority=self._source_priority)

    def compute_merged_availability(
        self,
        intervals: Iterable[HalfOpenInterval],
    ) -> dict[str, Any]:
        """Merge half-open intervals and return non-overlapping availability summary."""
        merged, merge_ops, invalid_count = merge_half_open_intervals(intervals)
        return {
            "intervals": [iv.to_dict() for iv in merged],
            "total_available_seconds": interval_union_duration(merged),
            "merged_count": merge_ops,
            "invalid_count": invalid_count,
        }
