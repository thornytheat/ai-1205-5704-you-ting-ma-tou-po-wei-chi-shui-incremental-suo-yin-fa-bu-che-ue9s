"""Public facade service for M4 atomic generation switching."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ..core.harbor_wal import ActivePointerRecord, HarborWalStore
from .contracts import AtomicSwitchResult, GenerationRecord
from .generation_router import GenerationRouter


class HarborAtomicSwitchService:
    """Manage staged generations and optimistic-lock atomic active pointer switches."""

    def __init__(self, store: HarborWalStore, view_dir: Path | None = None) -> None:
        self._router = GenerationRouter(store=store, view_dir=view_dir)

    def allocate_generation_id(self) -> int:
        return self._router.allocate_next_generation_id()

    def current_pointer(self) -> ActivePointerRecord:
        return self._router.current_pointer()

    def stage_generation(
        self,
        generation_id: int,
        config_hash: str,
        segment_digest: str,
        tombstone_digest: str,
        parent_generation_id: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> GenerationRecord:
        return self._router.register_staged_generation(
            generation_id=generation_id,
            config_hash=config_hash,
            segment_digest=segment_digest,
            tombstone_digest=tombstone_digest,
            parent_generation_id=parent_generation_id,
            metadata=metadata,
        )

    def publish_generation(
        self,
        generation_id: int,
        expected_lock_version: int,
    ) -> AtomicSwitchResult:
        """Atomically promote a staged generation to active using expected_lock_version."""
        return self._router.compare_and_swap_active(
            target_generation_id=generation_id,
            expected_lock_version=expected_lock_version,
            target_status="ACTIVE",
            previous_status="SUPERSEDED",
        )

    def switch_rollback_generation(
        self,
        target_generation_id: int,
        expected_lock_version: int,
    ) -> AtomicSwitchResult:
        """Atomically revert active generation pointer during dredge/recall rollback."""
        return self._router.compare_and_swap_active(
            target_generation_id=target_generation_id,
            expected_lock_version=expected_lock_version,
            target_status="ACTIVE",
            previous_status="ROLLED_BACK",
        )

    def get_generation(self, generation_id: int) -> GenerationRecord | None:
        return self._router.get_generation(generation_id)

    def mark_generation_status(self, generation_id: int, status: str) -> None:
        """Persist an explicit terminal generation status (e.g. ROLLED_BACK after unseal)."""
        self._router.update_generation_status(generation_id, status)

    def list_generations(self) -> list[GenerationRecord]:
        return self._router.list_generations()
