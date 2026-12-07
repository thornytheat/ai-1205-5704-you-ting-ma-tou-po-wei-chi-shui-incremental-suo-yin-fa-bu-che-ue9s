"""Top-level orchestration pipeline wiring all seven marina index subpackages."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Iterable

from .berth_delta_stream import BerthDeltaStreamService
from .berth_query_planner import BerthQueryPlannerService, BerthSearchQuery
from .core import (
    HarborWalStore,
    IdempotencyGuard,
    load_harbor_policy,
    resolve_state_dir,
)
from .draft_inverted_seg import DraftInvertedSegService
from .dredge_recall_rollback import DredgeRecallRequest, DredgeRecallRollbackService
from .harbor_atomic_switch import HarborAtomicSwitchService
from .marina_gen_journal import MarinaGenJournalService
from .shorepower_tombstone import ShorepowerTombstoneService


def default_sample_dir() -> Path:
    env_dir = os.environ.get("MARINA_SAMPLE_DIR")
    if env_dir:
        return Path(env_dir)
    package_root = Path(__file__).resolve().parents[2]
    candidate = package_root / "sample_data"
    if candidate.is_dir():
        return candidate
    return Path("sample_data")


class MarinaIndexEngine:
    """Facade orchestrating delta ingestion, incremental indexing, switching, search, rollback, and audit."""

    def __init__(
        self,
        state_dir: str | Path | None = None,
        policy_path: str | Path | None = None,
    ) -> None:
        self.state_dir = resolve_state_dir(state_dir)
        self.policy, self.config_hash = load_harbor_policy(policy_path)
        self.store = HarborWalStore(self.state_dir / "harbor_index.db")

        self.delta_service = BerthDeltaStreamService(
            source_priority=self.policy.get("source_priority"),
        )
        self.segment_service = DraftInvertedSegService(
            store=self.store,
            max_cache_entries=int(self.policy.get("cache", {}).get("max_entries", 256)),
        )
        self.tombstone_service = ShorepowerTombstoneService(store=self.store)
        self.switch_service = HarborAtomicSwitchService(
            store=self.store,
            view_dir=self.state_dir,
        )
        self.planner_service = BerthQueryPlannerService(
            segment_service=self.segment_service,
            tombstone_service=self.tombstone_service,
            switch_service=self.switch_service,
            policy=self.policy,
            config_hash=self.config_hash,
        )
        self.rollback_service = DredgeRecallRollbackService(
            segment_service=self.segment_service,
            tombstone_service=self.tombstone_service,
            switch_service=self.switch_service,
        )
        self.journal_service = MarinaGenJournalService(
            store=self.store,
            export_dir=self.state_dir,
        )
        self.idempotency_guard = IdempotencyGuard(self.store)

    def publish_delta_batch(
        self,
        raw_deltas: Iterable[dict[str, Any]],
        raw_notices: Iterable[dict[str, Any]] = (),
        expected_lock_version: int | None = None,
        incremental: bool = True,
        order_id: str | None = None,
    ) -> dict[str, Any]:
        """Ingest deltas and dredge notices, build segments, and atomically switch active generation."""
        deltas_list = list(raw_deltas)
        notices_list = list(raw_notices)
        idem = self.idempotency_guard.begin(
            order_id,
            order_kind="PUBLISH",
            request_payload={
                "deltas": deltas_list,
                "notices": notices_list,
                "expected_lock_version": expected_lock_version,
                "incremental": incremental,
            },
        )
        if idem is not None and idem.replay:
            return self.idempotency_guard.complete(idem, idem.stored.response, idem.stored.response_status)

        ptr = self.switch_service.current_pointer()
        base_gen_id = ptr.active_generation_id if (incremental and ptr.active_generation_id > 0) else None
        expected_ver = expected_lock_version if expected_lock_version is not None else ptr.lock_version

        ingestion = self.delta_service.ingest_raw_dicts(deltas_list)
        # Reserve the generation id under a WAL lock so a concurrent publish and
        # a dredge closure never stage the same generation id.
        new_gen_id = self.switch_service.allocate_generation_id()

        seg_snap, seg_report = self.segment_service.build_and_persist_generation(
            generation_id=new_gen_id,
            config_hash=self.config_hash,
            resolved_berths=ingestion.resolved_berths,
            deleted_berth_ids=ingestion.deleted_berth_ids,
            base_generation_id=base_gen_id,
            draft_bucket_step_m=float(self.policy.get("draft_bucket_step_m", 0.5)),
            loa_bucket_step_m=float(self.policy.get("loa_bucket_step_m", 3.0)),
        )
        tomb_snap = self.tombstone_service.compile_and_persist(
            generation_id=new_gen_id,
            raw_notices=notices_list,
            base_generation_id=base_gen_id,
        )
        self.switch_service.stage_generation(
            generation_id=new_gen_id,
            config_hash=self.config_hash,
            segment_digest=seg_snap.segment_digest,
            tombstone_digest=tomb_snap.tombstone_digest,
            parent_generation_id=base_gen_id,
            metadata={
                "batch_digest": ingestion.batch_digest,
                "conflict_count": len(ingestion.conflicts),
                "overlap_count": len(tomb_snap.overlap_conflicts),
            },
        )
        switch_res = self.switch_service.publish_generation(
            generation_id=new_gen_id,
            expected_lock_version=expected_ver,
        )
        journal_entry = self.journal_service.log_publish(
            switch_result=switch_res,
            batch_digest=ingestion.batch_digest,
            segment_digest=seg_snap.segment_digest,
            tombstone_digest=tomb_snap.tombstone_digest,
        )
        result = {
            "ingestion": ingestion.to_dict(),
            "segment_report": seg_report.to_dict(),
            "tombstone_digest": tomb_snap.tombstone_digest,
            "overlap_conflicts": [c.to_dict() for c in tomb_snap.overlap_conflicts],
            "switch_result": switch_res.to_dict(),
            "journal_receipt": journal_entry.to_dict(),
        }
        response_status = 200 if switch_res.committed else 409
        return self.idempotency_guard.complete(idem, result, response_status)

    def search_berths(self, raw_query: dict[str, Any]) -> dict[str, Any]:
        query = BerthSearchQuery.from_dict(raw_query)
        return self.planner_service.search(query).to_dict()

    def evaluate_queries(self, raw_queries: Iterable[dict[str, Any]], k: int = 5) -> dict[str, Any]:
        report = self.planner_service.evaluate_suite(raw_queries, k=k)
        self.journal_service.log_evaluation(report)
        return report.to_dict()

    def issue_dredge_recall(
        self,
        raw_recall: dict[str, Any],
        expected_lock_version: int | None = None,
        order_id: str | None = None,
    ) -> dict[str, Any]:
        req = DredgeRecallRequest.from_dict(raw_recall)
        effective_order_id = order_id or req.order_id or req.recall_id
        idem = self.idempotency_guard.begin(
            effective_order_id,
            order_kind="DREDGE_RECALL",
            request_payload={
                "recall": raw_recall,
                "expected_lock_version": expected_lock_version,
            },
        )
        if idem is not None and idem.replay:
            return self.idempotency_guard.complete(idem, idem.stored.response, idem.stored.response_status)

        receipt = self.rollback_service.issue_dredge_recall(
            request=req,
            config_hash=self.config_hash,
            expected_lock_version=expected_lock_version,
        )
        if not receipt.idempotent_replay:
            self.journal_service.log_rollback_receipt(receipt)
        response = receipt.to_dict()
        return self.idempotency_guard.complete(
            idem, response, 200 if receipt.committed else 409
        )

    def rollback(
        self,
        target_generation_id: int,
        reason: str = "Dredge recall reverted",
        expected_lock_version: int | None = None,
        order_id: str | None = None,
    ) -> dict[str, Any]:
        idem = self.idempotency_guard.begin(
            order_id,
            order_kind="GENERATION_ROLLBACK",
            request_payload={
                "target_generation_id": target_generation_id,
                "reason": reason,
                "expected_lock_version": expected_lock_version,
            },
        )
        if idem is not None and idem.replay:
            return self.idempotency_guard.complete(idem, idem.stored.response, idem.stored.response_status)

        receipt = self.rollback_service.rollback_to_generation(
            target_generation_id=target_generation_id,
            reason=reason,
            expected_lock_version=expected_lock_version,
            order_id=order_id,
        )
        if not receipt.idempotent_replay:
            self.journal_service.log_rollback_receipt(receipt)
        response = receipt.to_dict()
        return self.idempotency_guard.complete(
            idem, response, 200 if receipt.committed else 409
        )

    def reconcile(self, window_start: int = 1764910800, window_end: int = 1764925200) -> dict[str, Any]:
        ptr = self.switch_service.current_pointer()
        seg_snap = self.segment_service.load_generation_snapshot(ptr.active_generation_id)
        tomb_snap = self.tombstone_service.load_snapshot(ptr.active_generation_id)
        all_ids = sorted(seg_snap.docs.keys()) if seg_snap else []
        open_ids, _ = self.tombstone_service.filter_open_berths(
            snapshot=tomb_snap,
            berth_ids=all_ids,
            window_start=window_start,
            window_end=window_end,
        )
        tomb_count = len(all_ids) - len(open_ids)
        report = self.journal_service.reconcile_generation(
            total_indexed_berths=len(all_ids),
            tombstoned_berths_count=tomb_count,
            open_berths_count=len(open_ids),
        )
        return report.to_dict()

    def get_state_summary(self) -> dict[str, Any]:
        ptr = self.switch_service.current_pointer()
        gens = [g.to_dict() for g in self.switch_service.list_generations()]
        chain_ok, chain_errs = self.journal_service.verify_chain()
        return {
            "active_generation_id": ptr.active_generation_id,
            "config_hash": ptr.config_hash,
            "lock_version": ptr.lock_version,
            "generations_count": len(gens),
            "generations": gens,
            "segment_cache": self.segment_service.get_cache_telemetry(),
            "journal_chain_valid": chain_ok,
            "journal_chain_errors": chain_errs,
        }


def run_demo_workflow(
    state_dir: str | Path | None = None,
    sample_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Execute full end-to-end publish -> search/eval -> dredge recall -> rollback -> reconcile demo."""
    sdir = Path(sample_dir) if sample_dir else default_sample_dir()
    deltas_doc = json.loads((sdir / "harbor_berth_deltas.json").read_text(encoding="utf-8"))
    dredge_doc = json.loads((sdir / "dredge_closure_notices.json").read_text(encoding="utf-8"))
    queries_doc = json.loads((sdir / "vessel_queries_eval.json").read_text(encoding="utf-8"))

    engine = MarinaIndexEngine(state_dir=state_dir)
    publish_res = engine.publish_delta_batch(
        raw_deltas=deltas_doc["deltas"],
        raw_notices=dredge_doc["notices"],
    )
    gen1_id = publish_res["switch_result"]["active_generation_id"]
    eval_gen1 = engine.evaluate_queries(queries_doc["queries"], k=5)

    recall_res = engine.issue_dredge_recall(dredge_doc["emergency_dredge_batch"])
    search_during_recall = engine.search_berths(queries_doc["queries"][0])

    rollback_res = engine.rollback(
        target_generation_id=gen1_id,
        reason="Emergency channel depth cleared after tug survey",
    )
    search_after_rollback = engine.search_berths(queries_doc["queries"][0])
    reconcile_res = engine.reconcile()

    return {
        "mode": "demo",
        "published_generation_id": gen1_id,
        "eval_gen1": eval_gen1,
        "emergency_recall": recall_res,
        "search_during_recall_cache_status": search_during_recall["cache_status"],
        "tombstoned_during_recall": search_during_recall["tombstoned_berths"],
        "rollback_receipt": rollback_res,
        "search_after_rollback_cache_status": search_after_rollback["cache_status"],
        "reconciliation": reconcile_res,
    }


def run_degraded_workflow(
    state_dir: str | Path | None = None,
    sample_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Execute degraded edge-case suite covering all eight registered depth traps."""
    sdir = Path(sample_dir) if sample_dir else default_sample_dir()
    deltas_doc = json.loads((sdir / "harbor_berth_deltas.json").read_text(encoding="utf-8"))
    dredge_doc = json.loads((sdir / "dredge_closure_notices.json").read_text(encoding="utf-8"))
    queries_doc = json.loads((sdir / "vessel_queries_eval.json").read_text(encoding="utf-8"))

    engine = MarinaIndexEngine(state_dir=state_dir)
    reversed_deltas = list(reversed(deltas_doc["deltas"]))
    pub_forward = engine.publish_delta_batch(
        raw_deltas=deltas_doc["deltas"],
        raw_notices=dredge_doc["notices"],
    )
    stale_attempt = engine.switch_service.publish_generation(
        generation_id=pub_forward["switch_result"]["active_generation_id"],
        expected_lock_version=0,
    )
    reversed_ingest = engine.delta_service.ingest_raw_dicts(reversed_deltas)
    stress = queries_doc["degraded_stress_cases"]
    calibration = engine.planner_service.calibrate_logits(stress["extreme_logits"])
    eval_report = engine.evaluate_queries(queries_doc["queries"], k=5)

    return {
        "mode": "degraded",
        "order_invariant_digest_match": (
            pub_forward["ingestion"]["batch_digest"] == reversed_ingest.batch_digest
        ),
        "priority_conflicts_resolved": len(reversed_ingest.conflicts),
        "merged_adjacent_intervals": reversed_ingest.merged_adjacent_intervals,
        "dredge_overlap_conflicts": len(pub_forward["overlap_conflicts"]),
        "stale_cas_rejected": not stale_attempt.committed,
        "stale_cas_reason": stale_attempt.reason_code,
        "extreme_logits_prob_sum": round(calibration["prob_sum"], 8),
        "empty_relevant_count": eval_report["empty_relevant_count"],
    }
