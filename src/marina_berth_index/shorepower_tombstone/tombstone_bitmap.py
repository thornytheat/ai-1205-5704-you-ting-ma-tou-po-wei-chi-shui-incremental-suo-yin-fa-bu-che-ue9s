"""Half-open dredge closure window conflict detection and shore-power outage bitmasking."""

from __future__ import annotations

from typing import Iterable

from ..core.harbor_wal import ReasonCode, compute_digest
from .contracts import (
    DredgeClosureNotice,
    OverlapConflictRecord,
    TombstoneEvaluation,
    TombstoneSnapshot,
)

SHOREPOWER_BIT_MAP: dict[str, int] = {
    "30A": 0b001,
    "50A": 0b010,
    "3-phase": 0b100,
}


def half_open_overlaps(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    """Return True iff half-open windows [a_start, a_end) and [b_start, b_end) intersect."""
    return a_start < b_end and b_start < a_end


def compile_tombstone_snapshot(
    generation_id: int,
    notices: Iterable[DredgeClosureNotice],
    base_snapshot: TombstoneSnapshot | None = None,
) -> TombstoneSnapshot:
    """Compile closure notices into generation-scoped snapshot with overlap tagging."""
    grouped: dict[str, list[DredgeClosureNotice]] = {}
    if base_snapshot is not None:
        for bid, existing in base_snapshot.notices_by_berth.items():
            grouped[bid] = list(existing)

    rejected: list[dict[str, str]] = list(base_snapshot.rejected_notices) if base_snapshot else []
    seen_ids = {
        n.notice_id
        for items in grouped.values()
        for n in items
    }

    for notice in notices:
        if not notice.berth_id or not notice.notice_id:
            rejected.append(
                {
                    "notice_id": notice.notice_id,
                    "berth_id": notice.berth_id,
                    "reason_code": "MISSING_IDENTIFIER",
                }
            )
            continue
        if notice.end_epoch <= notice.start_epoch:
            rejected.append(
                {
                    "notice_id": notice.notice_id,
                    "berth_id": notice.berth_id,
                    "reason_code": ReasonCode.INVALID_INTERVAL,
                }
            )
            continue
        if notice.notice_id in seen_ids:
            continue
        seen_ids.add(notice.notice_id)
        grouped.setdefault(notice.berth_id, []).append(notice)

    normalized_by_berth: dict[str, tuple[DredgeClosureNotice, ...]] = {}
    overlaps: list[OverlapConflictRecord] = []

    for berth_id in sorted(grouped):
        ordered = sorted(
            grouped[berth_id],
            key=lambda item: (item.start_epoch, item.end_epoch, -item.priority, item.notice_id),
        )
        normalized_by_berth[berth_id] = tuple(ordered)
        for i in range(len(ordered)):
            first = ordered[i]
            for j in range(i + 1, len(ordered)):
                second = ordered[j]
                if second.start_epoch >= first.end_epoch:
                    break
                if half_open_overlaps(first.start_epoch, first.end_epoch, second.start_epoch, second.end_epoch):
                    overlaps.append(
                        OverlapConflictRecord(
                            berth_id=berth_id,
                            earlier_notice_id=first.notice_id,
                            later_notice_id=second.notice_id,
                            overlap_start_epoch=max(first.start_epoch, second.start_epoch),
                            overlap_end_epoch=min(first.end_epoch, second.end_epoch),
                            reason_code=ReasonCode.OVERLAP_CONFLICT,
                        )
                    )

    digest_payload = {
        "generation_id": generation_id,
        "notices_by_berth": {
            bid: [n.to_dict() for n in items]
            for bid, items in normalized_by_berth.items()
        },
        "overlap_conflicts": [c.to_dict() for c in overlaps],
    }
    return TombstoneSnapshot(
        generation_id=generation_id,
        tombstone_digest=compute_digest(digest_payload),
        notices_by_berth=normalized_by_berth,
        overlap_conflicts=tuple(overlaps),
        rejected_notices=tuple(rejected),
    )


def evaluate_berth_window(
    snapshot: TombstoneSnapshot | None,
    berth_id: str,
    window_start: int,
    window_end: int,
) -> TombstoneEvaluation:
    """Evaluate dredge tombstone and shore-power outage bitmask for [window_start, window_end)."""
    if snapshot is None or window_end <= window_start:
        return TombstoneEvaluation(
            berth_id=berth_id,
            is_tombstoned=False,
            offline_shorepower=(),
            matched_notice_ids=(),
            shorepower_mask_bits=0,
            reason_codes=(),
        )

    notices = snapshot.notices_by_berth.get(berth_id, ())
    is_closed = False
    offline_tiers: set[str] = set()
    matched_ids: list[str] = []
    reason_codes: list[str] = []

    for notice in notices:
        if not half_open_overlaps(notice.start_epoch, notice.end_epoch, window_start, window_end):
            continue
        matched_ids.append(notice.notice_id)
        if notice.reason_code not in reason_codes:
            reason_codes.append(notice.reason_code)
        if notice.closure_type in {"dredge_excavation", "emergency_dredge_recall", "full_berth_closure"}:
            is_closed = True
        for tier in notice.shorepower_offline:
            offline_tiers.add(tier)

    mask_bits = 0
    for tier in offline_tiers:
        mask_bits |= SHOREPOWER_BIT_MAP.get(tier, 0)

    ordered_offline = tuple(t for t in ("30A", "50A", "3-phase") if t in offline_tiers)
    return TombstoneEvaluation(
        berth_id=berth_id,
        is_tombstoned=is_closed,
        offline_shorepower=ordered_offline,
        matched_notice_ids=tuple(matched_ids),
        shorepower_mask_bits=mask_bits,
        reason_codes=tuple(reason_codes),
    )
