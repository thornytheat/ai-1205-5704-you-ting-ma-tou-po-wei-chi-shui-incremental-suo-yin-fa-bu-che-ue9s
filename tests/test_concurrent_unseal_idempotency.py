"""Contract tests for concurrent write safety, unseal-scope adjudication, and idempotency."""

from __future__ import annotations

import threading
import tempfile
import unittest
from pathlib import Path

from marina_berth_index.berth_delta_stream import BerthDeltaStreamService
from marina_berth_index.core import (
    HarborWalStore,
    IdempotencyGuard,
    MarinaIndexError,
    ReasonCode,
    canonical_request_digest,
)
from marina_berth_index.draft_inverted_seg import DraftInvertedSegService
from marina_berth_index.dredge_recall_rollback import (
    DredgeRecallRequest,
    DredgeRecallRollbackService,
    UNSEAL_FULL_GENERATION,
    UNSEAL_LOCAL_INCREMENTAL,
)
from marina_berth_index.dredge_recall_rollback.unseal_scope import (
    UNSEAL_ADJUDICATED,
    adjudicate_unseal_scope,
)
from marina_berth_index.harbor_atomic_switch import HarborAtomicSwitchService
from marina_berth_index.shorepower_tombstone import ShorepowerTombstoneService
from marina_berth_index.pipeline import MarinaIndexEngine


def _delta(event_id: str, berth_id: str, draft: float) -> dict:
    return {
        "event_id": event_id,
        "berth_id": berth_id,
        "pier": "Pier-A",
        "action": "UPSERT",
        "source_tier": "harbor_master",
        "event_epoch": 100,
        "sequence_no": 1,
        "loa_max_m": 20.0,
        "beam_max_m": 5.5,
        "draft_limit_m": draft,
        "shorepower": ["50A"],
        "facility_tags": ["fuel_dock"],
        "availability_intervals": [{"start_epoch": 1000, "end_epoch": 9000}],
        "berth_fee_cny_hr": 400.0,
    }


def _build_services(tmp: Path):
    store = HarborWalStore(tmp / "test.db")
    seg_svc = DraftInvertedSegService(store)
    tomb_svc = ShorepowerTombstoneService(store)
    sw_svc = HarborAtomicSwitchService(store, view_dir=tmp)
    rb_svc = DredgeRecallRollbackService(seg_svc, tomb_svc, sw_svc)
    return store, seg_svc, tomb_svc, sw_svc, rb_svc


def _publish_generation(seg_svc, tomb_svc, sw_svc, gen_id, config_hash, deltas, notices=()):
    resolved = BerthDeltaStreamService().ingest_raw_dicts(deltas).resolved_berths
    seg, _ = seg_svc.build_and_persist_generation(gen_id, config_hash, resolved)
    tomb = tomb_svc.compile_and_persist(gen_id, notices)
    sw_svc.stage_generation(gen_id, config_hash, seg.segment_digest, tomb.tombstone_digest)
    return seg, tomb


class TestGenerationReservationAndCollision(unittest.TestCase):
    """Concurrent publish and dredge closure must never share a generation id."""

    def test_concurrent_reservation_returns_unique_monotonic_ids(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            ids: list[int] = []
            errors: list[Exception] = []
            barrier = threading.Barrier(8)

            def reserve() -> None:
                try:
                    barrier.wait()
                    for _ in range(25):
                        ids.append(store.reserve_generation_id())
                except Exception as exc:  # pragma: no cover - defensive
                    errors.append(exc)

            threads = [threading.Thread(target=reserve) for _ in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            self.assertEqual(errors, [])
            self.assertEqual(len(ids), 200)
            self.assertEqual(len(set(ids)), 200)
            self.assertEqual(sorted(ids), list(range(1, 201)))

    def test_staging_duplicate_generation_id_raises_collision(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, seg_svc, tomb_svc, sw_svc, _ = _build_services(Path(tmp))
            seg, tomb = _publish_generation(
                seg_svc, tomb_svc, sw_svc, 1, "cfg1", [_delta("E1", "A-01", 3.4)]
            )
            # The helper above already staged generation 1; re-staging the same
            # generation id must fail hard rather than clobber the snapshot.
            with self.assertRaises(MarinaIndexError) as ctx:
                sw_svc.stage_generation(1, "cfg1", seg.segment_digest, tomb.tombstone_digest)
            self.assertEqual(ctx.exception.reason_code, ReasonCode.GENERATION_ID_COLLISION)

    def test_snapshot_tables_reject_duplicate_generation_id(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store, seg_svc, tomb_svc, _, _ = _build_services(Path(tmp))
            resolved = BerthDeltaStreamService().ingest_raw_dicts(
                [_delta("E1", "A-01", 3.4)]
            ).resolved_berths
            seg_svc.build_and_persist_generation(7, "cfg1", resolved)
            with self.assertRaises(MarinaIndexError) as ctx:
                seg_svc.build_and_persist_generation(7, "cfg1", resolved)
            self.assertEqual(ctx.exception.reason_code, ReasonCode.GENERATION_ID_COLLISION)

            tomb_svc.compile_and_persist(9, [])
            with self.assertRaises(MarinaIndexError) as ctx2:
                tomb_svc.compile_and_persist(9, [])
            self.assertEqual(ctx2.exception.reason_code, ReasonCode.GENERATION_ID_COLLISION)


class TestVoidedGenerationGuard(unittest.TestCase):
    """A generation already rolled back can never be selected as a rollback target again."""

    def test_rolled_back_generation_is_rejected_as_target(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, seg_svc, tomb_svc, sw_svc, rb_svc = _build_services(Path(tmp))
            # G1 baseline published.
            _publish_generation(
                seg_svc, tomb_svc, sw_svc, 1, "cfg1", [_delta("E1", "A-01", 3.4)]
            )
            sw_svc.publish_generation(1, expected_lock_version=0)

            # G2 emergency recall, then a full rollback to baseline G1 marks G2 ROLLED_BACK.
            rb_svc.issue_dredge_recall(
                DredgeRecallRequest("RCL-1", ("A-01",), 1500, 4500, "silt"),
                config_hash="cfg1",
            )
            first_rb = rb_svc.rollback_to_generation(target_generation_id=1, reason="cleared")
            self.assertTrue(first_rb.committed)
            self.assertEqual(first_rb.unseal_scope, UNSEAL_FULL_GENERATION)
            self.assertEqual(sw_svc.current_pointer().active_generation_id, 1)
            self.assertEqual(sw_svc.get_generation(2).status, "ROLLED_BACK")

            # A new G3 is published incrementally, after which attempting to
            # roll back to the voided G2 must be rejected.
            g3_id = sw_svc.allocate_generation_id()
            resolved = BerthDeltaStreamService().ingest_raw_dicts(
                [_delta("E3", "A-01", 3.6)]
            ).resolved_berths
            seg3, _ = seg_svc.build_and_persist_generation(
                g3_id, "cfg1", resolved, base_generation_id=1
            )
            tomb3 = tomb_svc.compile_and_persist(g3_id, [], base_generation_id=1)
            sw_svc.stage_generation(
                g3_id, "cfg1", seg3.segment_digest, tomb3.tombstone_digest,
                parent_generation_id=1,
            )
            sw_svc.publish_generation(g3_id, expected_lock_version=sw_svc.current_pointer().lock_version)

            with self.assertRaises(MarinaIndexError) as ctx:
                rb_svc.rollback_to_generation(target_generation_id=2, reason="retry voided")
            self.assertEqual(ctx.exception.reason_code, ReasonCode.ROLLBACK_TARGET_VOIDED)
            self.assertIsNotNone(tomb_svc.load_snapshot(1))


class TestUnsealScopeAdjudication(unittest.TestCase):
    """The system adjudicates full-generation rewind vs. local incremental unseal."""

    def _bootstrap_with_recall(self, tmp: Path):
        _, seg_svc, tomb_svc, sw_svc, rb_svc = _build_services(tmp)
        _publish_generation(
            seg_svc, tomb_svc, sw_svc, 1, "cfg1", [_delta("E1", "A-01", 3.4)]
        )
        sw_svc.publish_generation(1, expected_lock_version=0)
        receipt = rb_svc.issue_dredge_recall(
            DredgeRecallRequest("RCL-1", ("A-01",), 1500, 4500, "silt"),
            config_hash="cfg1",
        )
        return seg_svc, tomb_svc, sw_svc, rb_svc, receipt

    def test_clean_recall_rolls_back_full_generation_to_baseline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, sw_svc, rb_svc, recall = self._bootstrap_with_recall(Path(tmp))
            self.assertEqual(recall.to_generation_id, 2)
            receipt = rb_svc.rollback_to_generation(target_generation_id=1, reason="cleared")
            self.assertTrue(receipt.committed)
            self.assertEqual(receipt.unseal_scope, UNSEAL_FULL_GENERATION)
            self.assertEqual(receipt.to_generation_id, 1)
            self.assertEqual(sw_svc.current_pointer().active_generation_id, 1)
            self.assertIn("lock_version", receipt.to_dict())

    def test_concurrent_draft_increment_forces_local_unseal_and_preserves_it(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            seg_svc, tomb_svc, sw_svc, rb_svc, recall = self._bootstrap_with_recall(Path(tmp))
            # After the recall, a concurrent berth draft increment is published
            # as an incremental G3 built on top of the active G2.
            g3_id = sw_svc.allocate_generation_id()
            self.assertEqual(g3_id, 3)
            resolved = BerthDeltaStreamService().ingest_raw_dicts(
                [_delta("E2", "B-07", 4.2)]
            ).resolved_berths
            seg3, _ = seg_svc.build_and_persist_generation(
                g3_id, "cfg1", resolved, base_generation_id=recall.to_generation_id
            )
            tomb3 = tomb_svc.compile_and_persist(
                g3_id, [], base_generation_id=recall.to_generation_id
            )
            sw_svc.stage_generation(
                g3_id, "cfg1", seg3.segment_digest, tomb3.tombstone_digest,
                parent_generation_id=recall.to_generation_id,
            )
            sw_svc.publish_generation(g3_id, expected_lock_version=sw_svc.current_pointer().lock_version)
            self.assertEqual(sw_svc.current_pointer().active_generation_id, 3)

            # Operator asks to lift the G2 recall; system must keep B-07 via local unseal.
            receipt = rb_svc.rollback_to_generation(target_generation_id=2, reason="lift recall")
            self.assertTrue(receipt.committed)
            self.assertEqual(receipt.unseal_scope, UNSEAL_LOCAL_INCREMENTAL)
            self.assertIn("B-07", receipt.preserved_concurrent_berths)
            new_active = sw_svc.current_pointer().active_generation_id
            self.assertGreater(new_active, 3)

            new_seg = seg_svc.load_generation_snapshot(new_active)
            self.assertIn("B-07", new_seg.docs)  # concurrent draft increment preserved
            self.assertIn("A-01", new_seg.docs)  # carried-forward baseline berth preserved

            new_tomb = tomb_svc.load_snapshot(new_active)
            ev = tomb_svc.evaluate_berth(new_tomb, "A-01", 2000, 3000)
            self.assertFalse(ev.is_tombstoned)  # recall closure lifted

    def test_concurrent_shorepower_maintenance_is_preserved_under_local_unseal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            seg_svc, tomb_svc, sw_svc, rb_svc, recall = self._bootstrap_with_recall(Path(tmp))
            # A concurrent shore-power maintenance notice on a different berth, G3.
            g3_id = sw_svc.allocate_generation_id()
            maintenance_notice = {
                "notice_id": "PWR-900",
                "berth_id": "C-09",
                "closure_type": "shorepower_maintenance",
                "reason_code": "BREAKER_TRIP_INSPECTION",
                "start_epoch": 1500,
                "end_epoch": 4500,
                "shorepower_offline": ["50A"],
                "priority": 80,
            }
            resolved = BerthDeltaStreamService().ingest_raw_dicts(
                [_delta("E1", "A-01", 3.4)]
            ).resolved_berths
            seg3, _ = seg_svc.build_and_persist_generation(
                g3_id, "cfg1", resolved, base_generation_id=recall.to_generation_id
            )
            tomb3 = tomb_svc.compile_and_persist(
                g3_id, [maintenance_notice], base_generation_id=recall.to_generation_id
            )
            sw_svc.stage_generation(
                g3_id, "cfg1", seg3.segment_digest, tomb3.tombstone_digest,
                parent_generation_id=recall.to_generation_id,
            )
            sw_svc.publish_generation(g3_id, expected_lock_version=sw_svc.current_pointer().lock_version)

            receipt = rb_svc.rollback_to_generation(target_generation_id=2, reason="lift recall")
            self.assertEqual(receipt.unseal_scope, UNSEAL_LOCAL_INCREMENTAL)
            self.assertIn("PWR-900", receipt.preserved_concurrent_notices)

            new_tomb = tomb_svc.load_snapshot(receipt.to_generation_id)
            # The recalled dredge closure on A-01 is lifted.
            self.assertFalse(
                tomb_svc.evaluate_berth(new_tomb, "A-01", 2000, 3000).is_tombstoned
            )
            # The concurrent shore-power maintenance on C-09 is retained.
            c09 = tomb_svc.evaluate_berth(new_tomb, "C-09", 2000, 3000)
            self.assertIn("PWR-900", c09.matched_notice_ids)
            self.assertIn("50A", c09.offline_shorepower)


class TestIdempotencyGuard(unittest.TestCase):
    """A timed-out retry of the same order must take effect at most once."""

    def test_replay_returns_stored_response_without_re_execution(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            guard = IdempotencyGuard(store)
            digest = canonical_request_digest("PUBLISH", {"x": 1})

            first = guard.begin("ORD-1", "PUBLISH", {"x": 1})
            self.assertIsNotNone(first)
            self.assertFalse(first.replay)
            out1 = guard.complete(first, {"generation_id": 5, "lock_version": 1}, 200)
            self.assertFalse(out1["idempotent_replay"])

            second = guard.begin("ORD-1", "PUBLISH", {"x": 1})
            self.assertTrue(second.replay)
            out2 = guard.complete(second, {"generation_id": 999}, 200)
            self.assertTrue(out2["idempotent_replay"])
            self.assertEqual(out2["generation_id"], 5)  # original response, not the new one
            self.assertEqual(out2["replay_reason_code"], ReasonCode.IDEMPOTENT_REPLAY)
            self.assertEqual(canonical_request_digest("PUBLISH", {"x": 1}), digest)

    def test_reused_order_id_with_different_body_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            guard = IdempotencyGuard(store)
            first = guard.begin("ORD-2", "PUBLISH", {"x": 1})
            guard.complete(first, {"ok": True}, 200)
            with self.assertRaises(MarinaIndexError) as ctx:
                guard.begin("ORD-2", "PUBLISH", {"x": 2})
            self.assertEqual(ctx.exception.reason_code, ReasonCode.IDEMPOTENCY_KEY_REUSED)

    def test_none_order_id_bypasses_idempotency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            guard = IdempotencyGuard(store)
            self.assertIsNone(guard.begin(None, "PUBLISH", {"x": 1}))
            self.assertIsNone(guard.begin("  ", "PUBLISH", {"x": 1}))


class TestEngineLevelIdempotency(unittest.TestCase):
    """End-to-end exactly-once semantics across publish, recall, and rollback entries."""

    def test_publish_order_retry_applies_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            engine = MarinaIndexEngine(state_dir=tmp)
            payload = {
                "deltas": [_delta("E1", "A-01", 3.4)],
                "order_id": "PUB-ORDER-1",
            }
            first = engine.publish_delta_batch(
                raw_deltas=payload["deltas"], order_id="PUB-ORDER-1"
            )
            first_gen = first["switch_result"]["active_generation_id"]
            self.assertFalse(first["idempotent_replay"])
            lock_after_first = engine.switch_service.current_pointer().lock_version

            second = engine.publish_delta_batch(
                raw_deltas=payload["deltas"], order_id="PUB-ORDER-1"
            )
            self.assertTrue(second["idempotent_replay"])
            self.assertEqual(
                second["switch_result"]["active_generation_id"], first_gen
            )
            # No new generation or lock bump on replay.
            self.assertEqual(
                engine.switch_service.current_pointer().lock_version, lock_after_first
            )
            self.assertEqual(len(engine.switch_service.list_generations()), 1)

    def test_recall_retry_by_recall_id_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            engine = MarinaIndexEngine(state_dir=tmp)
            engine.publish_delta_batch(raw_deltas=[_delta("E1", "A-01", 3.4)])
            recall_body = {
                "recall_id": "RCL-IDEM-1",
                "affected_berths": ["A-01"],
                "closure_window": {"start_epoch": 1500, "end_epoch": 4500},
                "reason": "silt",
            }
            first = engine.issue_dredge_recall(dict(recall_body))
            self.assertFalse(first["idempotent_replay"])
            gen_after_first = engine.switch_service.current_pointer().active_generation_id

            second = engine.issue_dredge_recall(dict(recall_body))
            self.assertTrue(second["idempotent_replay"])
            self.assertEqual(second["to_generation_id"], first["to_generation_id"])
            self.assertEqual(
                engine.switch_service.current_pointer().active_generation_id,
                gen_after_first,
            )

    def test_rollback_order_retry_applies_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            engine = MarinaIndexEngine(state_dir=tmp)
            engine.publish_delta_batch(raw_deltas=[_delta("E1", "A-01", 3.4)])
            engine.issue_dredge_recall(
                {
                    "recall_id": "RCL-X",
                    "affected_berths": ["A-01"],
                    "closure_window": {"start_epoch": 1500, "end_epoch": 4500},
                    "reason": "silt",
                }
            )
            first = engine.rollback(
                target_generation_id=1, reason="clear", order_id="RB-ORDER-1"
            )
            self.assertFalse(first["idempotent_replay"])
            lock_after_first = engine.switch_service.current_pointer().lock_version

            second = engine.rollback(
                target_generation_id=1, reason="clear", order_id="RB-ORDER-1"
            )
            self.assertTrue(second["idempotent_replay"])
            self.assertEqual(
                engine.switch_service.current_pointer().lock_version, lock_after_first
            )

    def test_reused_publish_order_id_with_different_body_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            engine = MarinaIndexEngine(state_dir=tmp)
            engine.publish_delta_batch(
                raw_deltas=[_delta("E1", "A-01", 3.4)], order_id="DUP-1"
            )
            with self.assertRaises(MarinaIndexError) as ctx:
                engine.publish_delta_batch(
                    raw_deltas=[_delta("E2", "A-02", 4.0)], order_id="DUP-1"
                )
            self.assertEqual(ctx.exception.reason_code, ReasonCode.IDEMPOTENCY_KEY_REUSED)


class TestConcurrentPublishCas(unittest.TestCase):
    """Two concurrent writers cannot clobber each other's active snapshot."""

    def test_concurrent_publish_only_one_commits_per_lock_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            engine = MarinaIndexEngine(state_dir=tmp)
            engine.publish_delta_batch(raw_deltas=[_delta("E0", "A-01", 3.0)])
            base_version = engine.switch_service.current_pointer().lock_version
            commits: list[bool] = []
            barrier = threading.Barrier(2)

            def publish(draft: float) -> None:
                barrier.wait()
                res = engine.publish_delta_batch(
                    raw_deltas=[_delta(f"E-{draft}", "A-01", draft)],
                    expected_lock_version=base_version,
                )
                commits.append(res["switch_result"]["committed"])

            t1 = threading.Thread(target=publish, args=(3.5,))
            t2 = threading.Thread(target=publish, args=(3.9,))
            t1.start()
            t2.start()
            t1.join()
            t2.join()

            self.assertEqual(sorted(commits), [False, True])
            ptr = engine.switch_service.current_pointer()
            self.assertEqual(ptr.lock_version, base_version + 1)


class TestUnsealScopePureFunction(unittest.TestCase):
    """Deterministic unit coverage of the system adjudication without SQLite side effects."""

    def _snapshots(self, tmp: Path):
        _, seg_svc, tomb_svc, _, _ = _build_services(tmp)
        return seg_svc, tomb_svc

    def test_full_scope_when_active_is_recall_without_concurrent_work(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            seg_svc, tomb_svc = self._snapshots(Path(tmp))
            resolved = BerthDeltaStreamService().ingest_raw_dicts(
                [_delta("E1", "A-01", 3.4)]
            ).resolved_berths
            base_seg, _ = seg_svc.build_and_persist_generation(1, "cfg1", resolved)
            base_tomb = tomb_svc.compile_and_persist(1, [])
            recall_seg, _ = seg_svc.build_and_persist_generation(
                2, "cfg1", resolved, base_generation_id=1
            )
            recall_tomb = tomb_svc.compile_and_persist(
                2,
                [
                    {
                        "notice_id": "RCL-1-A-01",
                        "berth_id": "A-01",
                        "closure_type": "emergency_dredge_recall",
                        "reason_code": "RECALL:RCL-1",
                        "start_epoch": 1500,
                        "end_epoch": 4500,
                        "shorepower_offline": ["50A"],
                        "priority": 100,
                    }
                ],
                base_generation_id=1,
            )
            decision = adjudicate_unseal_scope(
                baseline_generation_id=1,
                recall_generation_id=2,
                active_generation_id=2,
                baseline_segment=base_seg,
                baseline_tombstone=base_tomb,
                recall_segment=recall_seg,
                recall_tombstone=recall_tomb,
                active_segment=recall_seg,
                active_tombstone=recall_tomb,
            )
            self.assertEqual(decision.scope, UNSEAL_FULL_GENERATION)
            self.assertEqual(decision.target_generation_id, 1)
            self.assertEqual(decision.to_dict()["adjudication_source"], UNSEAL_ADJUDICATED)
            self.assertIn("RCL-1-A-01", decision.lifted_notice_ids)

    def test_local_scope_when_active_generation_added_concurrent_berth(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            seg_svc, tomb_svc = self._snapshots(Path(tmp))
            base_resolved = BerthDeltaStreamService().ingest_raw_dicts(
                [_delta("E1", "A-01", 3.4)]
            ).resolved_berths
            base_seg, _ = seg_svc.build_and_persist_generation(1, "cfg1", base_resolved)
            base_tomb = tomb_svc.compile_and_persist(1, [])
            recall_seg, _ = seg_svc.build_and_persist_generation(
                2, "cfg1", base_resolved, base_generation_id=1
            )
            recall_tomb = tomb_svc.compile_and_persist(2, [], base_generation_id=1)
            active_resolved = BerthDeltaStreamService().ingest_raw_dicts(
                [_delta("E1", "A-01", 3.4), _delta("E2", "B-07", 4.2)]
            ).resolved_berths
            active_seg, _ = seg_svc.build_and_persist_generation(
                3, "cfg1", active_resolved, base_generation_id=2
            )
            active_tomb = tomb_svc.compile_and_persist(3, [], base_generation_id=2)

            decision = adjudicate_unseal_scope(
                baseline_generation_id=1,
                recall_generation_id=2,
                active_generation_id=3,
                baseline_segment=base_seg,
                baseline_tombstone=base_tomb,
                recall_segment=recall_seg,
                recall_tombstone=recall_tomb,
                active_segment=active_seg,
                active_tombstone=active_tomb,
            )
            self.assertEqual(decision.scope, UNSEAL_LOCAL_INCREMENTAL)
            self.assertIn("B-07", decision.concurrent_berth_deltas)
            self.assertIn("ACTIVE_GENERATION_MOVED_PAST_RECALL:G3", decision.reasons)


if __name__ == "__main__":
    unittest.main()
