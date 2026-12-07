"""System-adjudicated unseal scope for lifting an emergency dredge recall generation.

Two rollback semantics are possible once a dredge closure generation is
reversed:

* ``FULL_GENERATION_ROLLBACK`` rewinds the whole active pointer to an older
  baseline generation. It restores that baseline quickly, but also erases
  concurrent berth draft increments and shore-power maintenance committed in
  between.
* ``LOCAL_INCREMENTAL_UNSEAL`` keeps every concurrent increment and only lifts
  the recalled closures, rebuilding a fresh generation. It protects concurrent
  updates but does not perform a literal whole-generation pointer rewind.

The system, not the operator, decides which semantics apply by comparing the
verified baseline the operator asks to restore, the active recall generation,
and the current active generation.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from ..draft_inverted_seg.contracts import SegmentSnapshot
from ..shorepower_tombstone.contracts import DredgeClosureNotice, TombstoneSnapshot

UNSEAL_FULL_GENERATION = "FULL_GENERATION_ROLLBACK"
UNSEAL_LOCAL_INCREMENTAL = "LOCAL_INCREMENTAL_UNSEAL"
UNSEAL_ADJUDICATED = "SYSTEM_ADJUDICATED"

EMERGENCY_RECALL_TYPES = frozenset(
    {"emergency_dredge_recall", "dredge_excavation", "full_berth_closure"}
)


@dataclass(frozen=True)
class UnsealScopeDecision:
    """Deterministic verdict describing how a recall generation should be lifted."""

    scope: str
    target_generation_id: int
    recall_generation_id: int
    concurrent_berth_deltas: tuple[str, ...]
    concurrent_closure_notice_ids: tuple[str, ...]
    lifted_notice_ids: tuple[str, ...]
    reasons: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, object]:
        return {
            "scope": self.scope,
            "adjudication_source": UNSEAL_ADJUDICATED,
            "target_generation_id": self.target_generation_id,
            "recall_generation_id": self.recall_generation_id,
            "concurrent_berth_deltas": list(self.concurrent_berth_deltas),
            "concurrent_closure_notice_ids": list(self.concurrent_closure_notice_ids),
            "lifted_notice_ids": list(self.lifted_notice_ids),
            "reasons": list(self.reasons),
        }


def _emergency_notices(snapshot: TombstoneSnapshot) -> list[DredgeClosureNotice]:
    notices: list[DredgeClosureNotice] = []
    for per_berth in snapshot.notices_by_berth.values():
        for notice in per_berth:
            if notice.closure_type in EMERGENCY_RECALL_TYPES:
                notices.append(notice)
    return notices


def _all_notice_ids(snapshot: TombstoneSnapshot) -> set[str]:
    return {
        notice.notice_id
        for per_berth in snapshot.notices_by_berth.values()
        for notice in per_berth
    }


def adjudicate_unseal_scope(
    *,
    baseline_generation_id: int,
    recall_generation_id: int,
    active_generation_id: int,
    baseline_segment: SegmentSnapshot,
    baseline_tombstone: TombstoneSnapshot,
    recall_segment: SegmentSnapshot,
    recall_tombstone: TombstoneSnapshot,
    active_segment: SegmentSnapshot,
    active_tombstone: TombstoneSnapshot,
) -> UnsealScopeDecision:
    """Decide full-generation rollback vs. local incremental unseal.

    A full rewind is only safe when the active pointer is still the recall
    generation and the recall introduced no lasting concurrent work beyond
    its own closures. Any berth document change or extra closure present in the
    active generation but absent from the baseline forces a local incremental
    unseal so concurrent updates are preserved.
    """
    emergency_notices = _emergency_notices(recall_tombstone)
    lifted_notice_ids = tuple(sorted(n.notice_id for n in emergency_notices))
    emergency_ids = set(lifted_notice_ids)

    # Berth documents that differ between the verified baseline and the current
    # active snapshot are concurrent draft/capability increments that must be
    # protected from a whole-generation rewind.
    concurrent_berths: list[str] = []
    baseline_docs = baseline_segment.docs
    active_docs = active_segment.docs
    for berth_id in sorted(set(baseline_docs) | set(active_docs)):
        baseline_doc = baseline_docs.get(berth_id)
        active_doc = active_docs.get(berth_id)
        if baseline_doc is None or active_doc is None:
            concurrent_berths.append(berth_id)
            continue
        if active_doc.to_dict() != baseline_doc.to_dict():
            concurrent_berths.append(berth_id)

    # Closures present now but absent from the verified baseline, excluding the
    # recall closures that this operation is about to lift, are concurrent
    # shore-power maintenance or other dredge work that must survive.
    baseline_notice_ids = _all_notice_ids(baseline_tombstone)
    active_notice_ids = _all_notice_ids(active_tombstone)
    concurrent_notices = tuple(
        sorted(active_notice_ids - baseline_notice_ids - emergency_ids)
    )

    active_moved_past_recall = active_generation_id != recall_generation_id

    reasons: list[str] = []
    if active_moved_past_recall:
        reasons.append(
            f"ACTIVE_GENERATION_MOVED_PAST_RECALL:G{active_generation_id}"
        )
    if concurrent_berths:
        reasons.append(
            "CONCURRENT_BERTH_DELTA_DETECTED:" + ",".join(concurrent_berths)
        )
    if concurrent_notices:
        reasons.append(
            "CONCURRENT_CLOSURE_DETECTED:" + ",".join(concurrent_notices)
        )

    if active_moved_past_recall or concurrent_berths or concurrent_notices:
        scope = UNSEAL_LOCAL_INCREMENTAL
        reasons.append(
            "PRESERVE_CONCURRENT_UPDATES_VIA_LOCAL_INCREMENTAL_UNSEAL"
        )
        target_generation_id = recall_generation_id
    else:
        scope = UNSEAL_FULL_GENERATION
        reasons.append(
            f"NO_CONCURRENT_UPDATE_REWIND_TO_BASELINE_G{baseline_generation_id}"
        )
        target_generation_id = baseline_generation_id

    return UnsealScopeDecision(
        scope=scope,
        target_generation_id=target_generation_id,
        recall_generation_id=recall_generation_id,
        concurrent_berth_deltas=tuple(concurrent_berths),
        concurrent_closure_notice_ids=concurrent_notices,
        lifted_notice_ids=lifted_notice_ids,
        reasons=tuple(reasons),
    )
