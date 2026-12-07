"""Public facade service for M6 emergency dredge recall and generation rollback."""

from __future__ import annotations

from ..draft_inverted_seg.service import DraftInvertedSegService
from ..harbor_atomic_switch.service import HarborAtomicSwitchService
from ..shorepower_tombstone.service import ShorepowerTombstoneService
from .contracts import DredgeRecallRequest, RollbackReceipt, RollbackRequest
from .rollback_coordinator import RollbackCoordinator


class DredgeRecallRollbackService:
    """Coordinate emergency dredge closure batches and atomic generation rollbacks."""

    def __init__(
        self,
        segment_service: DraftInvertedSegService,
        tombstone_service: ShorepowerTombstoneService,
        switch_service: HarborAtomicSwitchService,
    ) -> None:
        self._coordinator = RollbackCoordinator(
            segment_service=segment_service,
            tombstone_service=tombstone_service,
            switch_service=switch_service,
        )

    def rollback_to_generation(
        self,
        target_generation_id: int,
        reason: str,
        expected_lock_version: int | None = None,
        operator_id: str = "harbor_control",
        order_id: str | None = None,
    ) -> RollbackReceipt:
        req = RollbackRequest(
            target_generation_id=target_generation_id,
            reason=reason,
            expected_lock_version=expected_lock_version,
            operator_id=operator_id,
            order_id=order_id,
        )
        return self._coordinator.execute_rollback(req)

    def issue_dredge_recall(
        self,
        request: DredgeRecallRequest,
        config_hash: str,
        expected_lock_version: int | None = None,
    ) -> RollbackReceipt:
        return self._coordinator.execute_emergency_recall(
            request=request,
            config_hash=config_hash,
            expected_lock_version=expected_lock_version,
        )
