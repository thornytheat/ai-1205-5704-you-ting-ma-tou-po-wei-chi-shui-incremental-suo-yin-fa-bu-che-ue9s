"""Deterministic berth delta ingestion, priority conflict resolution, and interval merging."""

from __future__ import annotations

from typing import Iterable

from ..core.harbor_wal import ReasonCode, compute_digest
from .contracts import (
    BerthDeltaEvent,
    DeltaIngestionResult,
    HalfOpenInterval,
    PriorityConflictRecord,
    ResolvedBerthSpec,
)

DEFAULT_SOURCE_PRIORITY: dict[str, int] = {
    "harbor_master": 100,
    "dredge_dispatch": 90,
    "dock_sensor": 70,
    "operator_manual": 50,
    "telemetry_sync": 30,
}

VALID_SHOREPOWER_TIERS = ("30A", "50A", "3-phase")


def normalize_shorepower_tiers(tiers: Iterable[str]) -> tuple[str, ...]:
    """Canonicalize shore-power capability labels in fixed engineering order."""
    lookup = {tier.lower(): tier for tier in VALID_SHOREPOWER_TIERS}
    present = {lookup[t.lower()] for t in tiers if t.lower() in lookup}
    return tuple(tier for tier in VALID_SHOREPOWER_TIERS if tier in present)


def merge_half_open_intervals(
    intervals: Iterable[HalfOpenInterval],
) -> tuple[tuple[HalfOpenInterval, ...], int, int]:
    """Merge [start, end) intervals without double-counting boundary epochs.

    Returns (merged_intervals, merged_count, invalid_count).
    """
    valid: list[HalfOpenInterval] = []
    invalid_count = 0
    for iv in intervals:
        if iv.end_epoch <= iv.start_epoch:
            invalid_count += 1
            continue
        valid.append(iv)
    if not valid:
        return (), 0, invalid_count

    ordered = sorted(valid, key=lambda item: (item.start_epoch, item.end_epoch))
    merged: list[HalfOpenInterval] = [ordered[0]]
    merge_ops = 0
    for current in ordered[1:]:
        tail = merged[-1]
        if current.start_epoch <= tail.end_epoch:
            merged[-1] = HalfOpenInterval(
                start_epoch=tail.start_epoch,
                end_epoch=max(tail.end_epoch, current.end_epoch),
            )
            merge_ops += 1
        else:
            merged.append(current)
    return tuple(merged), merge_ops, invalid_count


def interval_union_duration(intervals: Iterable[HalfOpenInterval]) -> int:
    """Compute exact non-overlapping duration sum across half-open [start, end) windows."""
    merged, _, _ = merge_half_open_intervals(intervals)
    return sum(iv.duration_seconds() for iv in merged)


def validate_delta_event(event: BerthDeltaEvent) -> str | None:
    """Return error reason string if delta event violates physical/structural invariants."""
    if not event.berth_id or not event.event_id:
        return "MISSING_IDENTIFIER"
    if event.action not in {"UPSERT", "DELETE"}:
        return "UNSUPPORTED_ACTION"
    if event.action == "UPSERT":
        if event.loa_max_m <= 0.0 or event.beam_max_m <= 0.0 or event.draft_limit_m <= 0.0:
            return "NON_POSITIVE_DIMENSIONS"
        if any(iv.end_epoch <= iv.start_epoch for iv in event.availability_intervals):
            return ReasonCode.INVALID_INTERVAL
    return None


def priority_sort_key(
    event: BerthDeltaEvent,
    source_priority: dict[str, int] | None = None,
) -> tuple[int, int, int, str]:
    """Order-invariant total-order ranking key for conflicting berth deltas."""
    table = source_priority if source_priority is not None else DEFAULT_SOURCE_PRIORITY
    tier_rank = int(table.get(event.source_tier, 10))
    return (tier_rank, event.event_epoch, event.sequence_no, event.event_id)


def resolve_berth_delta_batch(
    events: Iterable[BerthDeltaEvent],
    source_priority: dict[str, int] | None = None,
) -> DeltaIngestionResult:
    """Resolve a batch of delta events deterministically regardless of input arrival order."""
    table = source_priority if source_priority is not None else DEFAULT_SOURCE_PRIORITY
    grouped: dict[str, list[BerthDeltaEvent]] = {}
    rejected: list[dict[str, str]] = []

    for event in events:
        err = validate_delta_event(event)
        if err is not None:
            rejected.append(
                {
                    "event_id": event.event_id,
                    "berth_id": event.berth_id,
                    "reason_code": err,
                }
            )
            continue
        grouped.setdefault(event.berth_id, []).append(event)

    resolved: dict[str, ResolvedBerthSpec] = {}
    deleted_ids: list[str] = []
    conflicts: list[PriorityConflictRecord] = []
    total_merged = 0

    for berth_id in sorted(grouped):
        candidates = sorted(
            grouped[berth_id],
            key=lambda ev: priority_sort_key(ev, table),
            reverse=True,
        )
        winner = candidates[0]
        win_prio = int(table.get(winner.source_tier, 10))

        for loser in candidates[1:]:
            loser_prio = int(table.get(loser.source_tier, 10))
            conflicts.append(
                PriorityConflictRecord(
                    berth_id=berth_id,
                    winning_event_id=winner.event_id,
                    winning_source_tier=winner.source_tier,
                    winning_priority=win_prio,
                    superseded_event_id=loser.event_id,
                    superseded_source_tier=loser.source_tier,
                    superseded_priority=loser_prio,
                    reason_code=ReasonCode.PRIORITY_CONFLICT_RESOLVED,
                )
            )

        if winner.action == "DELETE":
            deleted_ids.append(berth_id)
            continue

        merged_intervals, merged_ops, _ = merge_half_open_intervals(winner.availability_intervals)
        total_merged += merged_ops
        total_seconds = sum(iv.duration_seconds() for iv in merged_intervals)
        resolved[berth_id] = ResolvedBerthSpec(
            berth_id=berth_id,
            pier=winner.pier,
            action=winner.action,
            winning_event_id=winner.event_id,
            source_tier=winner.source_tier,
            priority_score=win_prio,
            event_epoch=winner.event_epoch,
            loa_max_m=round(winner.loa_max_m, 3),
            beam_max_m=round(winner.beam_max_m, 3),
            draft_limit_m=round(winner.draft_limit_m, 3),
            shorepower=normalize_shorepower_tiers(winner.shorepower),
            facility_tags=tuple(sorted(set(winner.facility_tags))),
            availability_intervals=merged_intervals,
            total_available_seconds=total_seconds,
            berth_fee_cny_hr=round(winner.berth_fee_cny_hr, 2),
        )

    payload_for_digest = {
        "resolved": {k: v.to_dict() for k, v in resolved.items()},
        "deleted": deleted_ids,
        "rejected": rejected,
    }
    return DeltaIngestionResult(
        batch_digest=compute_digest(payload_for_digest),
        resolved_berths=resolved,
        deleted_berth_ids=tuple(deleted_ids),
        conflicts=tuple(conflicts),
        rejected_events=tuple(rejected),
        merged_adjacent_intervals=total_merged,
    )
