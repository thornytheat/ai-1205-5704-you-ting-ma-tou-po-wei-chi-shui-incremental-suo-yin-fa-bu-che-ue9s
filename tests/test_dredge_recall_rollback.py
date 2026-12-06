"""Independent contract tests for M6 dredge_recall_rollback."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from marina_berth_index.berth_delta_stream import BerthDeltaStreamService
from marina_berth_index.core import HarborWalStore, MarinaIndexError, ReasonCode
from marina_berth_index.draft_inverted_seg import DraftInvertedSegService
from marina_berth_index.dredge_recall_rollback import (
    DredgeRecallRequest,
    DredgeRecallRollbackService,
)
from marina_berth_index.harbor_atomic_switch import HarborAtomicSwitchService
from marina_berth_index.shorepower_tombstone import ShorepowerTombstoneService


def _bootstrap_two_generations(tmp_dir: Path):
    store = HarborWalStore(tmp_dir / "test.db")
    seg_svc = DraftInvertedSegService(store)
    tomb_svc = ShorepowerTombstoneService(store)
    sw_svc = HarborAtomicSwitchService(store, view_dir=tmp_dir)
    rb_svc = DredgeRecallRollbackService(seg_svc, tomb_svc, sw_svc)

    b1 = BerthDeltaStreamService().ingest_raw_dicts(
        [
            {
                "event_id": "E1",
                "berth_id": "A-01",
                "pier": "Pier-A",
                "action": "UPSERT",
                "source_tier": "harbor_master",
                "event_epoch": 100,
                "loa_max_m": 20.0,
                "beam_max_m": 5.5,
                "draft_limit_m": 3.6,
                "shorepower": ["50A"],
                "facility_tags": ["fuel_dock"],
                "availability_intervals": [{"start_epoch": 1000, "end_epoch": 9000}],
            }
        ]
    ).resolved_berths
    s1, _ = seg_svc.build_and_persist_generation(1, "cfg1", b1)
    t1 = tomb_svc.compile_and_persist(1, [])
    sw_svc.stage_generation(1, "cfg1", s1.segment_digest, t1.tombstone_digest)
    sw_svc.publish_generation(1, expected_lock_version=0)
    return store, seg_svc, tomb_svc, sw_svc, rb_svc


class TestDredgeRecallRollback(unittest.TestCase):
    """Contract tests for M6 emergency dredge recall and atomic generation rollback."""

    def test_issue_emergency_dredge_recall_creates_sealed_generation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, tomb_svc, sw_svc, rb_svc = _bootstrap_two_generations(Path(tmp))
            receipt = rb_svc.issue_dredge_recall(
                DredgeRecallRequest(
                    recall_id="RCL-101",
                    affected_berths=("A-01",),
                    window_start=1500,
                    window_end=4500,
                    reason="Channel shoaling",
                ),
                config_hash="cfg1",
            )
            self.assertTrue(receipt.committed)
            self.assertEqual(receipt.operation_kind, "EMERGENCY_DREDGE_RECALL")
            self.assertEqual(receipt.from_generation_id, 1)
            self.assertEqual(receipt.to_generation_id, 2)
            self.assertEqual(sw_svc.current_pointer().active_generation_id, 2)

            tomb2 = tomb_svc.load_snapshot(2)
            self.assertTrue(tomb_svc.evaluate_berth(tomb2, "A-01", 2000, 3000).is_tombstoned)

    def test_rollback_reverts_active_generation_and_marks_prior_rolled_back(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, tomb_svc, sw_svc, rb_svc = _bootstrap_two_generations(Path(tmp))
            rb_svc.issue_dredge_recall(
                DredgeRecallRequest("RCL-102", ("A-01",), 1500, 4500, "Silt check"),
                config_hash="cfg1",
            )
            rb_receipt = rb_svc.rollback_to_generation(
                target_generation_id=1,
                reason="Sounding cleared berth A-01",
            )
            self.assertTrue(rb_receipt.committed)
            self.assertEqual(rb_receipt.reason_code, ReasonCode.ROLLBACK_COMMITTED)
            self.assertEqual(rb_receipt.from_generation_id, 2)
            self.assertEqual(rb_receipt.to_generation_id, 1)
            self.assertEqual(sw_svc.current_pointer().active_generation_id, 1)
            self.assertEqual(sw_svc.get_generation(2).status, "ROLLED_BACK")
            tomb1 = tomb_svc.load_snapshot(1)
            self.assertFalse(tomb_svc.evaluate_berth(tomb1, "A-01", 2000, 3000).is_tombstoned)

    def test_rollback_with_stale_lock_version_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, _, sw_svc, rb_svc = _bootstrap_two_generations(Path(tmp))
            rb_svc.issue_dredge_recall(
                DredgeRecallRequest("RCL-103", ("A-01",), 1500, 4500, "Silt check"),
                config_hash="cfg1",
            )
            # Current lock_version is 2; passing stale lock_version=1 must fail CAS
            stale_receipt = rb_svc.rollback_to_generation(
                target_generation_id=1,
                reason="Stale operator attempt",
                expected_lock_version=1,
            )
            self.assertFalse(stale_receipt.committed)
            self.assertEqual(stale_receipt.reason_code, ReasonCode.STALE_GENERATION_CONFLICT)
            self.assertEqual(sw_svc.current_pointer().active_generation_id, 2)

    def test_rollback_missing_generation_raises_domain_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, _, _, rb_svc = _bootstrap_two_generations(Path(tmp))
            with self.assertRaises(MarinaIndexError) as ctx:
                rb_svc.rollback_to_generation(target_generation_id=77, reason="Missing")
            self.assertEqual(ctx.exception.reason_code, ReasonCode.ROLLBACK_TARGET_NOT_FOUND)

    def test_emergency_recall_before_initial_publish_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "empty.db")
            rb_svc = DredgeRecallRollbackService(
                DraftInvertedSegService(store),
                ShorepowerTombstoneService(store),
                HarborAtomicSwitchService(store),
            )
            with self.assertRaises(MarinaIndexError) as ctx:
                rb_svc.issue_dredge_recall(
                    DredgeRecallRequest("RCL-0", ("A-01",), 100, 200, "Too early"),
                    config_hash="cfg1",
                )
            self.assertEqual(ctx.exception.reason_code, ReasonCode.ROLLBACK_TARGET_NOT_FOUND)

    def test_recall_request_from_dict_parses_closure_window(self) -> None:
        req = DredgeRecallRequest.from_dict(
            {
                "recall_id": "RCL-901",
                "affected_berths": ["A-02", "C-03"],
                "closure_window": {"start_epoch": 1764907200, "end_epoch": 1764936000},
                "reason": "Silt surge",
            }
        )
        self.assertEqual(req.recall_id, "RCL-901")
        self.assertEqual(req.affected_berths, ("A-02", "C-03"))
        self.assertEqual(req.window_start, 1764907200)


if __name__ == "__main__":
    unittest.main()
