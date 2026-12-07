"""Coordinator logic for rollback validation, emergency dredge recall, and receipt signing."""

from __future__ import annotations

from ..core.harbor_wal import MarinaIndexError, ReasonCode, compute_digest
from ..draft_inverted_seg.service import DraftInvertedSegService
from ..harbor_atomic_switch.service import HarborAtomicSwitchService
from ..shorepower_tombstone.contracts import DredgeClosureNotice
from ..shorepower_tombstone.service import ShorepowerTombstoneService
from .contracts import DredgeRecallRequest, RollbackReceipt, RollbackRequest
from .unseal_scope import (
    UNSEAL_FULL_GENERATION,
    UNSEAL_LOCAL_INCREMENTAL,
    adjudicate_unseal_scope,
)


class RollbackCoordinator:
    """Execute generation rollback and emergency dredge recall across M2/M3/M4."""

    def __init__(
        self,
        segment_service: DraftInvertedSegService,
        tombstone_service: ShorepowerTombstoneService,
        switch_service: HarborAtomicSwitchService,
    ) -> None:
        self._segment_service = segment_service
        self._tombstone_service = tombstone_service
        self._switch_service = switch_service

    def _load_generation_or_raise(self, generation_id: int):
        gen = self._switch_service.get_generation(generation_id)
        if gen is None:
            raise MarinaIndexError(
                ReasonCode.ROLLBACK_TARGET_NOT_FOUND,
                f"Cannot rollback to missing generation {generation_id}",
            )
        return gen

    def _assert_target_not_voided(self, generation_id: int) -> None:
        gen = self._load_generation_or_raise(generation_id)
        if gen.status == "ROLLED_BACK":
            raise MarinaIndexError(
                ReasonCode.ROLLBACK_TARGET_VOIDED,
                (
                    f"Generation {generation_id} was already rolled back and voided; a voided "
                    "generation can never be selected as a rollback target"
                ),
            )

    def execute_rollback(self, request: RollbackRequest) -> RollbackReceipt:
        """Revert a dredge closure generation, adjudicating full-rewind vs. local unseal scope."""
        ptr = self._switch_service.current_pointer()
        expected_ver = (
            request.expected_lock_version
            if request.expected_lock_version is not None
            else ptr.lock_version
        )
        # A generation that has already been rolled back is permanently voided.
        self._assert_target_not_voided(request.target_generation_id)

        # The requested target is the verified baseline generation to restore.
        baseline_seg = self._segment_service.load_generation_snapshot(request.target_generation_id)
        baseline_tomb = self._tombstone_service.load_snapshot(request.target_generation_id)
        if baseline_seg is None or baseline_tomb is None:
            raise MarinaIndexError(
                ReasonCode.ROLLBACK_TARGET_NOT_FOUND,
                f"Snapshot artifacts incomplete for generation {request.target_generation_id}",
            )

        active_seg = self._segment_service.load_generation_snapshot(ptr.active_generation_id)
        active_tomb = self._tombstone_service.load_snapshot(ptr.active_generation_id)
        if active_seg is None or active_tomb is None:
            raise MarinaIndexError(
                ReasonCode.ROLLBACK_TARGET_NOT_FOUND,
                f"Active generation {ptr.active_generation_id} snapshot artifacts are incomplete",
            )

        # Identify the emergency recall generation: it is the active generation
        # when the pointer has not moved, otherwise it is reconstructed from the
        # parent chain recorded at recall staging time.
        recall_generation_id = self._resolve_recall_generation_id(
            active_generation_id=ptr.active_generation_id,
            baseline_generation_id=request.target_generation_id,
        )
        recall_seg = self._segment_service.load_generation_snapshot(recall_generation_id)
        recall_tomb = self._tombstone_service.load_snapshot(recall_generation_id)
        if recall_seg is None or recall_tomb is None:
            raise MarinaIndexError(
                ReasonCode.ROLLBACK_TARGET_NOT_FOUND,
                f"Recall generation {recall_generation_id} snapshot artifacts are incomplete",
            )

        scope_decision = adjudicate_unseal_scope(
            baseline_generation_id=request.target_generation_id,
            recall_generation_id=recall_generation_id,
            active_generation_id=ptr.active_generation_id,
            baseline_segment=baseline_seg,
            baseline_tombstone=baseline_tomb,
            recall_segment=recall_seg,
            recall_tombstone=recall_tomb,
            active_segment=active_seg,
            active_tombstone=active_tomb,
        )

        if scope_decision.scope == UNSEAL_FULL_GENERATION:
            return self._commit_full_generation_rollback(
                request=request,
                expected_ver=expected_ver,
                from_generation_id=ptr.active_generation_id,
                target_generation_id=request.target_generation_id,
                target_seg=baseline_seg,
                target_tomb=baseline_tomb,
                scope_reasons=scope_decision.reasons,
                lifted_notice_ids=scope_decision.lifted_notice_ids,
            )
        return self._commit_local_incremental_unseal(
            request=request,
            expected_ver=expected_ver,
            recall_generation_id=recall_generation_id,
            active_generation_id=ptr.active_generation_id,
            active_seg=active_seg,
            active_tomb=active_tomb,
            scope_decision=scope_decision,
            active_config_hash=ptr.config_hash,
        )

    def _resolve_recall_generation_id(
        self,
        *,
        active_generation_id: int,
        baseline_generation_id: int,
    ) -> int:
        """Walk the parent chain to find the emergency recall above the baseline."""
        active_gen = self._switch_service.get_generation(active_generation_id)
        if active_gen is not None and "recall_id" in (active_gen.metadata or {}):
            return active_generation_id

        current_id = active_generation_id
        seen: set[int] = set()
        while current_id and current_id not in seen:
            seen.add(current_id)
            gen = self._switch_service.get_generation(current_id)
            if gen is None:
                break
            meta = gen.metadata or {}
            if "recall_id" in meta:
                return current_id
            parent = gen.parent_generation_id
            if parent is None or parent <= baseline_generation_id:
                break
            current_id = parent
        # Fall back to the active generation when no explicit recall marker exists.
        return active_generation_id

    def _commit_full_generation_rollback(
        self,
        *,
        request: RollbackRequest,
        expected_ver: int,
        from_generation_id: int,
        target_generation_id: int,
        target_seg,
        target_tomb,
        scope_reasons: tuple[str, ...],
        lifted_notice_ids: tuple[str, ...],
    ) -> RollbackReceipt:
        switch_res = self._switch_service.switch_rollback_generation(
            target_generation_id=target_generation_id,
            expected_lock_version=expected_ver,
        )
        reason_code = (
            ReasonCode.ROLLBACK_COMMITTED if switch_res.committed else switch_res.reason_code
        )
        receipt_body = {
            "operation_kind": "GENERATION_ROLLBACK",
            "unseal_scope": UNSEAL_FULL_GENERATION,
            "committed": switch_res.committed,
            "reason_code": reason_code,
            "from_generation_id": from_generation_id,
            "requested_target_generation_id": request.target_generation_id,
            "to_generation_id": switch_res.active_generation_id,
            "config_hash": switch_res.config_hash,
            "segment_digest": target_seg.segment_digest,
            "tombstone_digest": target_tomb.tombstone_digest,
            "lock_version": switch_res.new_lock_version,
            "lifted_notice_ids": list(lifted_notice_ids),
            "unseal_scope_reasons": list(scope_reasons),
            "operator_id": request.operator_id,
            "reason": request.reason,
        }
        receipt_digest = compute_digest(receipt_body)
        return RollbackReceipt(
            receipt_id=(
                f"RBT-{from_generation_id}-{target_generation_id}-{receipt_digest[:8]}"
            ),
            operation_kind="GENERATION_ROLLBACK",
            committed=switch_res.committed,
            reason_code=reason_code,
            from_generation_id=from_generation_id,
            to_generation_id=switch_res.active_generation_id,
            config_hash=switch_res.config_hash,
            segment_digest=target_seg.segment_digest,
            tombstone_digest=target_tomb.tombstone_digest,
            lock_version=switch_res.new_lock_version,
            operator_id=request.operator_id,
            reason=request.reason,
            receipt_digest=receipt_digest,
            requested_target_generation_id=request.target_generation_id,
            unseal_scope=UNSEAL_FULL_GENERATION,
            unseal_scope_reasons=scope_reasons,
            lifted_notice_ids=lifted_notice_ids,
            idempotent_order_id=request.order_id,
        )

    def _commit_local_incremental_unseal(
        self,
        *,
        request: RollbackRequest,
        expected_ver: int,
        recall_generation_id: int,
        active_generation_id: int,
        active_seg,
        active_tomb,
        scope_decision,
        active_config_hash: str,
    ) -> RollbackReceipt:
        """Build a fresh generation that preserves concurrent updates and only lifts recall closures."""
        new_gen_id = self._switch_service.allocate_generation_id()

        # Carry forward every current berth document by building incrementally
        # off the active segment so concurrent draft and shore-power increments
        # are preserved; only the tombstone closures are lifted below.
        new_seg, _ = self._segment_service.build_and_persist_generation(
            generation_id=new_gen_id,
            config_hash=active_config_hash,
            resolved_berths={},
            deleted_berth_ids=(),
            base_generation_id=active_generation_id,
        )

        unsealed_tomb = self._tombstone_service.build_unsealed_snapshot(
            generation_id=new_gen_id,
            base_snapshot=active_tomb,
            lifted_notice_ids=scope_decision.lifted_notice_ids,
        )
        self._tombstone_service.persist_snapshot(unsealed_tomb)

        self._switch_service.stage_generation(
            generation_id=new_gen_id,
            config_hash=active_config_hash,
            segment_digest=new_seg.segment_digest,
            tombstone_digest=unsealed_tomb.tombstone_digest,
            parent_generation_id=active_generation_id,
            metadata={
                "unseal_scope": UNSEAL_LOCAL_INCREMENTAL,
                "recall_generation_id": recall_generation_id,
                "lifted_notice_ids": list(scope_decision.lifted_notice_ids),
                "preserved_concurrent_berths": list(scope_decision.concurrent_berth_deltas),
                "preserved_concurrent_notices": list(scope_decision.concurrent_closure_notice_ids),
                "rollback_reason": request.reason,
            },
        )
        switch_res = self._switch_service.publish_generation(
            generation_id=new_gen_id,
            expected_lock_version=expected_ver,
        )
        if switch_res.committed and recall_generation_id != new_gen_id:
            # The lifted recall generation is now voided and must never be
            # re-selected as a rollback target, even under local unseal semantics.
            self._switch_service.mark_generation_status(
                recall_generation_id, "ROLLED_BACK"
            )
        reason_code = (
            ReasonCode.ROLLBACK_COMMITTED if switch_res.committed else switch_res.reason_code
        )
        receipt_body = {
            "operation_kind": "GENERATION_ROLLBACK",
            "unseal_scope": UNSEAL_LOCAL_INCREMENTAL,
            "committed": switch_res.committed,
            "reason_code": reason_code,
            "from_generation_id": active_generation_id,
            "requested_target_generation_id": request.target_generation_id,
            "to_generation_id": switch_res.active_generation_id,
            "config_hash": switch_res.config_hash,
            "segment_digest": new_seg.segment_digest,
            "tombstone_digest": unsealed_tomb.tombstone_digest,
            "lock_version": switch_res.new_lock_version,
            "lifted_notice_ids": list(scope_decision.lifted_notice_ids),
            "preserved_concurrent_berths": list(scope_decision.concurrent_berth_deltas),
            "preserved_concurrent_notices": list(scope_decision.concurrent_closure_notice_ids),
            "unseal_scope_reasons": list(scope_decision.reasons),
            "operator_id": request.operator_id,
            "reason": request.reason,
        }
        receipt_digest = compute_digest(receipt_body)
        return RollbackReceipt(
            receipt_id=f"RBT-LOCAL-{active_generation_id}-{new_gen_id}-{receipt_digest[:8]}",
            operation_kind="GENERATION_ROLLBACK",
            committed=switch_res.committed,
            reason_code=reason_code,
            from_generation_id=active_generation_id,
            to_generation_id=switch_res.active_generation_id,
            config_hash=switch_res.config_hash,
            segment_digest=new_seg.segment_digest,
            tombstone_digest=unsealed_tomb.tombstone_digest,
            lock_version=switch_res.new_lock_version,
            operator_id=request.operator_id,
            reason=request.reason,
            receipt_digest=receipt_digest,
            requested_target_generation_id=request.target_generation_id,
            unseal_scope=UNSEAL_LOCAL_INCREMENTAL,
            unseal_scope_reasons=scope_decision.reasons,
            lifted_notice_ids=scope_decision.lifted_notice_ids,
            preserved_concurrent_berths=scope_decision.concurrent_berth_deltas,
            preserved_concurrent_notices=scope_decision.concurrent_closure_notice_ids,
            idempotent_order_id=request.order_id,
        )

    def execute_emergency_recall(
        self,
        request: DredgeRecallRequest,
        config_hash: str,
        expected_lock_version: int | None = None,
    ) -> RollbackReceipt:
        """Stage and atomically publish an emergency dredge closure generation."""
        ptr = self._switch_service.current_pointer()
        base_gen_id = ptr.active_generation_id
        expected_ver = (
            expected_lock_version
            if expected_lock_version is not None
            else ptr.lock_version
        )
        if base_gen_id <= 0:
            raise MarinaIndexError(
                ReasonCode.ROLLBACK_TARGET_NOT_FOUND,
                "Cannot issue emergency dredge recall before initial generation is published",
            )

        # Reserve the generation id up front so a concurrent publish and this
        # closure can never stage the same generation id.
        new_gen_id = self._switch_service.allocate_generation_id()
        seg_snap, _ = self._segment_service.build_and_persist_generation(
            generation_id=new_gen_id,
            config_hash=config_hash,
            resolved_berths={},
            deleted_berth_ids=(),
            base_generation_id=base_gen_id,
        )
        notices = [
            DredgeClosureNotice(
                notice_id=f"{request.recall_id}-{bid}",
                berth_id=bid,
                closure_type="emergency_dredge_recall",
                reason_code=f"RECALL:{request.recall_id}",
                start_epoch=request.window_start,
                end_epoch=request.window_end,
                shorepower_offline=("30A", "50A", "3-phase"),
                priority=100,
            )
            for bid in request.affected_berths
        ]
        tomb_snap = self._tombstone_service.compile_and_persist(
            generation_id=new_gen_id,
            raw_notices=notices,
            base_generation_id=base_gen_id,
        )
        self._switch_service.stage_generation(
            generation_id=new_gen_id,
            config_hash=config_hash,
            segment_digest=seg_snap.segment_digest,
            tombstone_digest=tomb_snap.tombstone_digest,
            parent_generation_id=base_gen_id,
            metadata={"recall_id": request.recall_id, "reason": request.reason},
        )
        switch_res = self._switch_service.publish_generation(
            generation_id=new_gen_id,
            expected_lock_version=expected_ver,
        )
        receipt_body = {
            "operation_kind": "EMERGENCY_DREDGE_RECALL",
            "committed": switch_res.committed,
            "reason_code": switch_res.reason_code,
            "from_generation_id": base_gen_id,
            "to_generation_id": switch_res.active_generation_id,
            "config_hash": switch_res.config_hash,
            "segment_digest": seg_snap.segment_digest,
            "tombstone_digest": tomb_snap.tombstone_digest,
            "lock_version": switch_res.new_lock_version,
            "affected_berths": list(request.affected_berths),
        }
        receipt_digest = compute_digest(receipt_body)
        return RollbackReceipt(
            receipt_id=f"RCL-{request.recall_id}-{new_gen_id}-{receipt_digest[:8]}",
            operation_kind="EMERGENCY_DREDGE_RECALL",
            committed=switch_res.committed,
            reason_code=switch_res.reason_code,
            from_generation_id=base_gen_id,
            to_generation_id=switch_res.active_generation_id,
            config_hash=switch_res.config_hash,
            segment_digest=seg_snap.segment_digest,
            tombstone_digest=tomb_snap.tombstone_digest,
            lock_version=switch_res.new_lock_version,
            operator_id="dredge_dispatch",
            reason=request.reason,
            receipt_digest=receipt_digest,
            affected_berths=request.affected_berths,
            idempotent_order_id=request.order_id,
        )
