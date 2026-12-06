"""Independent contract tests for M3 shorepower_tombstone."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from marina_berth_index.core import HarborWalStore, ReasonCode
from marina_berth_index.shorepower_tombstone import ShorepowerTombstoneService


class TestShorepowerTombstone(unittest.TestCase):
    """Contract tests for M3 dredge closure half-open intervals and shore-power outage bitmaps."""

    def test_dredge_window_overlap_tagging(self) -> None:
        """Overlapping half-open dredge windows emit OVERLAP_CONFLICT and retain strictest mask."""
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            tomb_svc = ShorepowerTombstoneService(store)
            snap = tomb_svc.compile_and_persist(
                generation_id=1,
                raw_notices=[
                    {
                        "notice_id": "N-1",
                        "berth_id": "B-04",
                        "closure_type": "dredge_excavation",
                        "reason_code": "SILT_CLEARANCE",
                        "start_epoch": 1000,
                        "end_epoch": 3000,
                        "shorepower_offline": ["50A"],
                        "priority": 90,
                    },
                    {
                        "notice_id": "N-2",
                        "berth_id": "B-04",
                        "closure_type": "dredge_excavation",
                        "reason_code": "BARGE_MOORING",
                        "start_epoch": 2000,
                        "end_epoch": 4000,
                        "shorepower_offline": ["3-phase"],
                        "priority": 100,
                    },
                ],
            )
            self.assertEqual(len(snap.overlap_conflicts), 1)
            conflict = snap.overlap_conflicts[0]
            self.assertEqual(conflict.reason_code, ReasonCode.OVERLAP_CONFLICT)
            self.assertEqual(conflict.overlap_start_epoch, 2000)
            self.assertEqual(conflict.overlap_end_epoch, 3000)

            eval_overlap = tomb_svc.evaluate_berth(snap, "B-04", 2200, 2600)
            self.assertTrue(eval_overlap.is_tombstoned)
            self.assertEqual(eval_overlap.offline_shorepower, ("50A", "3-phase"))
            self.assertEqual(eval_overlap.shorepower_mask_bits, 0b110)

    def test_adjacent_half_open_dredge_notices_do_not_conflict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            tomb_svc = ShorepowerTombstoneService(store)
            snap = tomb_svc.compile_and_persist(
                generation_id=1,
                raw_notices=[
                    {
                        "notice_id": "N-A",
                        "berth_id": "A-01",
                        "closure_type": "dredge_excavation",
                        "start_epoch": 1000,
                        "end_epoch": 2000,
                        "shorepower_offline": ["30A"],
                    },
                    {
                        "notice_id": "N-B",
                        "berth_id": "A-01",
                        "closure_type": "dredge_excavation",
                        "start_epoch": 2000,
                        "end_epoch": 3000,
                        "shorepower_offline": ["50A"],
                    },
                ],
            )
            self.assertEqual(len(snap.overlap_conflicts), 0)
            eval_first = tomb_svc.evaluate_berth(snap, "A-01", 1500, 2000)
            self.assertEqual(eval_first.matched_notice_ids, ("N-A",))

    def test_shorepower_maintenance_does_not_tombstone_other_tiers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            tomb_svc = ShorepowerTombstoneService(store)
            snap = tomb_svc.compile_and_persist(
                generation_id=1,
                raw_notices=[
                    {
                        "notice_id": "PWR-1",
                        "berth_id": "C-09",
                        "closure_type": "shorepower_maintenance",
                        "reason_code": "BREAKER_TRIP",
                        "start_epoch": 1000,
                        "end_epoch": 2000,
                        "shorepower_offline": ["50A"],
                    }
                ],
            )
            open_for_30a, evals = tomb_svc.filter_open_berths(
                snap, ["C-09"], window_start=1200, window_end=1500, required_shorepower="30A"
            )
            self.assertEqual(open_for_30a, ["C-09"])
            self.assertFalse(evals["C-09"].is_tombstoned)

            open_for_50a, _ = tomb_svc.filter_open_berths(
                snap, ["C-09"], window_start=1200, window_end=1500, required_shorepower="50A"
            )
            self.assertEqual(open_for_50a, [])

    def test_rejects_inverted_closure_window(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            tomb_svc = ShorepowerTombstoneService(store)
            snap = tomb_svc.compile_and_persist(
                generation_id=1,
                raw_notices=[
                    {
                        "notice_id": "N-BAD",
                        "berth_id": "A-02",
                        "start_epoch": 5000,
                        "end_epoch": 4000,
                    }
                ],
            )
            self.assertEqual(len(snap.rejected_notices), 1)
            self.assertEqual(snap.rejected_notices[0]["reason_code"], ReasonCode.INVALID_INTERVAL)

    def test_base_generation_inheritance_and_persistence_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            tomb_svc = ShorepowerTombstoneService(store)
            tomb_svc.compile_and_persist(
                generation_id=1,
                raw_notices=[
                    {
                        "notice_id": "N-1",
                        "berth_id": "B-04",
                        "closure_type": "dredge_excavation",
                        "start_epoch": 1000,
                        "end_epoch": 2000,
                    }
                ],
            )
            snap2 = tomb_svc.compile_and_persist(
                generation_id=2,
                raw_notices=[
                    {
                        "notice_id": "N-2",
                        "berth_id": "C-03",
                        "closure_type": "dredge_excavation",
                        "start_epoch": 1000,
                        "end_epoch": 2000,
                    }
                ],
                base_generation_id=1,
            )
            self.assertIn("B-04", snap2.notices_by_berth)
            self.assertIn("C-03", snap2.notices_by_berth)
            reloaded = tomb_svc.load_snapshot(2)
            self.assertIsNotNone(reloaded)
            self.assertEqual(reloaded.tombstone_digest, snap2.tombstone_digest)

    def test_empty_window_or_missing_snapshot_returns_open(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            tomb_svc = ShorepowerTombstoneService(store)
            ev = tomb_svc.evaluate_berth(None, "A-01", 100, 200)
            self.assertFalse(ev.is_tombstoned)
            self.assertEqual(ev.shorepower_mask_bits, 0)


if __name__ == "__main__":
    unittest.main()
