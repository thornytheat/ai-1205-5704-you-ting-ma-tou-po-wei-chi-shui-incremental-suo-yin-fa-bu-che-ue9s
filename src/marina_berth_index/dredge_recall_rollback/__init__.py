"""M6: Emergency dredge recall and generation rollback coordinator."""

from .contracts import DredgeRecallRequest, RollbackReceipt, RollbackRequest
from .service import DredgeRecallRollbackService
from .unseal_scope import (
    UNSEAL_ADJUDICATED,
    UNSEAL_FULL_GENERATION,
    UNSEAL_LOCAL_INCREMENTAL,
    UnsealScopeDecision,
    adjudicate_unseal_scope,
)

__all__ = [
    "DredgeRecallRequest",
    "DredgeRecallRollbackService",
    "RollbackReceipt",
    "RollbackRequest",
    "UNSEAL_ADJUDICATED",
    "UNSEAL_FULL_GENERATION",
    "UNSEAL_LOCAL_INCREMENTAL",
    "UnsealScopeDecision",
    "adjudicate_unseal_scope",
]
