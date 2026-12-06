"""Public facade service for M7 generation journal and reconciliation."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ..berth_query_planner.contracts import EvalSuiteReport
from ..core.harbor_wal import HarborWalStore
from ..dredge_recall_rollback.contracts import RollbackReceipt
from ..harbor_atomic_switch.contracts import AtomicSwitchResult
from .contracts import JournalEntryRecord, ReconciliationReport
from .receipt_ledger import ReceiptLedger


class MarinaGenJournalService:
    """Record generation publish/rollback/eval receipts and reconcile harbor state."""

    def __init__(self, store: HarborWalStore, export_dir: Path | None = None) -> None:
        self._ledger = ReceiptLedger(store=store, export_dir=export_dir)

    def log_publish(
        self,
        switch_result: AtomicSwitchResult,
        batch_digest: str,
        segment_digest: str,
        tombstone_digest: str,
    ) -> JournalEntryRecord:
        receipt_id = (
            f"PUB-{switch_result.active_generation_id}-"
            f"v{switch_result.new_lock_version}-{switch_result.view_digest[:8]}"
        )
        return self._ledger.append_receipt(
            receipt_id=receipt_id,
            generation_id=switch_result.active_generation_id,
            event_kind="PUBLISH",
            reason_code=switch_result.reason_code,
            payload={
                "previous_generation_id": switch_result.previous_generation_id,
                "config_hash": switch_result.config_hash,
                "batch_digest": batch_digest,
                "segment_digest": segment_digest,
                "tombstone_digest": tombstone_digest,
                "lock_version": switch_result.new_lock_version,
            },
        )

    def log_rollback_receipt(self, receipt: RollbackReceipt) -> JournalEntryRecord:
        return self._ledger.append_receipt(
            receipt_id=receipt.receipt_id,
            generation_id=receipt.to_generation_id,
            event_kind=receipt.operation_kind,
            reason_code=receipt.reason_code,
            payload=receipt.to_dict(),
        )

    def log_evaluation(self, eval_report: EvalSuiteReport) -> JournalEntryRecord:
        receipt_id = f"EVAL-G{eval_report.generation_id}-{eval_report.config_hash[:8]}"
        return self._ledger.append_receipt(
            receipt_id=receipt_id,
            generation_id=eval_report.generation_id,
            event_kind="EVALUATION",
            reason_code="OK",
            payload={
                "config_hash": eval_report.config_hash,
                "k": eval_report.k,
                "valid_queries": eval_report.valid_queries,
                "empty_relevant_count": eval_report.empty_relevant_count,
                "macro_ndcg": eval_report.macro_ndcg,
                "macro_mrr": eval_report.macro_mrr,
                "macro_recall": eval_report.macro_recall,
            },
        )

    def list_entries(self, limit: int = 100) -> list[JournalEntryRecord]:
        return self._ledger.list_entries(limit=limit)

    def verify_chain(self) -> tuple[bool, list[str]]:
        return self._ledger.verify_chain()

    def reconcile_generation(
        self,
        total_indexed_berths: int,
        tombstoned_berths_count: int,
        open_berths_count: int,
    ) -> ReconciliationReport:
        return self._ledger.reconcile_active_generation(
            total_indexed_berths=total_indexed_berths,
            tombstoned_berths_count=tombstoned_berths_count,
            open_berths_count=open_berths_count,
        )
