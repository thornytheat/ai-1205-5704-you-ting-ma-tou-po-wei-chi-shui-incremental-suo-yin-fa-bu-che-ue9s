"""Coordinator logic for rollback validation, emergency dredge recall, and receipt signing."""

from __future__ import annotations

from ..core.harbor_wal import MarinaIndexError, ReasonCode, compute_digest
from ..draft_inverted_seg.service import DraftInvertedSegService
from ..harbor_atomic_switch.service import HarborAtomicSwitchService
from ..shorepower_tombstone.contracts import DredgeClosureNotice
from ..shorepower_tombstone.service import ShorepowerTombstoneService
from .contracts import DredgeRecallRequest, RollbackReceipt, RollbackRequest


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

    def execute_rollback(self, request: RollbackRequest) -> RollbackReceipt:
        """Revert active pointer to target_generation_id with optimistic lock verification."""
        ptr = self._switch_service.current_pointer()
        expected_ver = (
            request.expected_lock_version
            if request.expected_lock_version is not None
            else ptr.lock_version
        )
        target_gen = self._switch_service.get_generation(request.target_generation_id)
        if target_gen is None:
            raise MarinaIndexError(
                ReasonCode.ROLLBACK_TARGET_NOT_FOUND,
                f"Cannot rollback to missing generation {request.target_generation_id}",
            )

        seg_snap = self._segment_service.load_generation_snapshot(request.target_generation_id)
        tomb_snap = self._tombstone_service.load_snapshot(request.target_generation_id)
        if seg_snap is None or tomb_snap is None:
            raise MarinaIndexError(
                ReasonCode.ROLLBACK_TARGET_NOT_FOUND,
                f"Snapshot artifacts incomplete for generation {request.target_generation_id}",
            )

        switch_res = self._switch_service.switch_rollback_generation(
            target_generation_id=request.target_generation_id,
            expected_lock_version=expected_ver,
        )

        reason_code = (
            ReasonCode.ROLLBACK_COMMITTED
            if switch_res.committed
            else switch_res.reason_code
        )
        receipt_body = {
            "operation_kind": "GENERATION_ROLLBACK",
            "committed": switch_res.committed,
            "reason_code": reason_code,
            "from_generation_id": ptr.active_generation_id,
            "to_generation_id": switch_res.active_generation_id,
            "config_hash": switch_res.config_hash,
            "segment_digest": seg_snap.segment_digest,
            "tombstone_digest": tomb_snap.tombstone_digest,
            "lock_version": switch_res.new_lock_version,
            "operator_id": request.operator_id,
            "reason": request.reason,
        }
        receipt_digest = compute_digest(receipt_body)
        return RollbackReceipt(
            receipt_id=f"RBT-{ptr.active_generation_id}-{request.target_generation_id}-{receipt_digest[:8]}",
            operation_kind="GENERATION_ROLLBACK",
            committed=switch_res.committed,
            reason_code=reason_code,
            from_generation_id=ptr.active_generation_id,
            to_generation_id=switch_res.active_generation_id,
            config_hash=switch_res.config_hash,
            segment_digest=seg_snap.segment_digest,
            tombstone_digest=tomb_snap.tombstone_digest,
            lock_version=switch_res.new_lock_version,
            operator_id=request.operator_id,
            reason=request.reason,
            receipt_digest=receipt_digest,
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
        )
