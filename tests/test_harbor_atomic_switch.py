"""Independent contract tests for M4 harbor_atomic_switch."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from marina_berth_index.berth_delta_stream import BerthDeltaStreamService
from marina_berth_index.core import HarborWalStore, MarinaIndexError, ReasonCode
from marina_berth_index.draft_inverted_seg import DraftInvertedSegService
from marina_berth_index.harbor_atomic_switch import HarborAtomicSwitchService
from marina_berth_index.shorepower_tombstone import ShorepowerTombstoneService


def _prepare_gen(
    store: HarborWalStore,
    seg_svc: DraftInvertedSegService,
    tomb_svc: ShorepowerTombstoneService,
    gen_id: int,
    config_hash: str,
) -> tuple[str, str]:
    resolved = BerthDeltaStreamService().ingest_raw_dicts(
        [
            {
                "event_id": f"E-{gen_id}",
                "berth_id": "A-01",
                "pier": "Pier-A",
                "action": "UPSERT",
                "source_tier": "harbor_master",
                "event_epoch": 100 + gen_id,
                "loa_max_m": 20.0,
                "beam_max_m": 5.2,
                "draft_limit_m": 3.5 + 0.1 * gen_id,
                "shorepower": ["50A"],
                "facility_tags": ["fuel_dock"],
                "availability_intervals": [{"start_epoch": 1000, "end_epoch": 5000}],
            }
        ]
    ).resolved_berths
    seg_snap, _ = seg_svc.build_and_persist_generation(gen_id, config_hash, resolved)
    tomb_snap = tomb_svc.compile_and_persist(gen_id, [])
    return seg_snap.segment_digest, tomb_snap.tombstone_digest


class TestHarborAtomicSwitch(unittest.TestCase):
    """Contract tests for M4 SQLite WAL generation staging and optimistic-lock CAS."""

    def test_optimistic_lock_rejects_stale_commit(self) -> None:
        """Stale writer with outdated lock_version is rejected without clobbering active gen."""
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            store = HarborWalStore(state_dir / "test.db")
            seg_svc = DraftInvertedSegService(store)
            tomb_svc = ShorepowerTombstoneService(store)
            sw_svc = HarborAtomicSwitchService(store, view_dir=state_dir)

            sd1, td1 = _prepare_gen(store, seg_svc, tomb_svc, 1, "cfg1")
            sw_svc.stage_generation(1, "cfg1", sd1, td1)
            res1 = sw_svc.publish_generation(1, expected_lock_version=0)
            self.assertTrue(res1.committed)
            self.assertEqual(res1.new_lock_version, 1)

            sd2, td2 = _prepare_gen(store, seg_svc, tomb_svc, 2, "cfg1")
            sw_svc.stage_generation(2, "cfg1", sd2, td2, parent_generation_id=1)

            # Writer A reads lock_version=1, Writer B also reads lock_version=1
            res_b = sw_svc.publish_generation(2, expected_lock_version=1)
            self.assertTrue(res_b.committed)
            self.assertEqual(res_b.active_generation_id, 2)
            self.assertEqual(res_b.new_lock_version, 2)

            # Writer A attempts stale CAS with lock_version=1 -> must be rejected!
            sd3, td3 = _prepare_gen(store, seg_svc, tomb_svc, 3, "cfg1")
            sw_svc.stage_generation(3, "cfg1", sd3, td3, parent_generation_id=1)
            stale_res = sw_svc.publish_generation(3, expected_lock_version=1)
            self.assertFalse(stale_res.committed)
            self.assertEqual(stale_res.reason_code, ReasonCode.STALE_GENERATION_CONFLICT)
            self.assertEqual(sw_svc.current_pointer().active_generation_id, 2)

    def test_atomic_view_json_written_on_switch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            store = HarborWalStore(state_dir / "test.db")
            seg_svc = DraftInvertedSegService(store)
            tomb_svc = ShorepowerTombstoneService(store)
            sw_svc = HarborAtomicSwitchService(store, view_dir=state_dir)

            sd1, td1 = _prepare_gen(store, seg_svc, tomb_svc, 1, "cfg1")
            sw_svc.stage_generation(1, "cfg1", sd1, td1)
            res = sw_svc.publish_generation(1, expected_lock_version=0)

            view_path = state_dir / "active_generation_view.json"
            self.assertTrue(view_path.is_file())
            view = json.loads(view_path.read_text(encoding="utf-8"))
            self.assertEqual(view["active_generation_id"], 1)
            self.assertEqual(view["view_digest"], res.view_digest)

    def test_stage_rejects_mismatched_segment_digest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            seg_svc = DraftInvertedSegService(store)
            tomb_svc = ShorepowerTombstoneService(store)
            sw_svc = HarborAtomicSwitchService(store)

            _, td1 = _prepare_gen(store, seg_svc, tomb_svc, 1, "cfg1")
            with self.assertRaises(MarinaIndexError) as ctx:
                sw_svc.stage_generation(1, "cfg1", "wrong_digest", td1)
            self.assertEqual(ctx.exception.reason_code, "MISSING_OR_MISMATCHED_SEGMENT")

    def test_publish_nonexistent_generation_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            sw_svc = HarborAtomicSwitchService(store)
            with self.assertRaises(MarinaIndexError) as ctx:
                sw_svc.publish_generation(999, expected_lock_version=0)
            self.assertEqual(ctx.exception.reason_code, ReasonCode.ROLLBACK_TARGET_NOT_FOUND)

    def test_generation_status_transitions_active_to_superseded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            seg_svc = DraftInvertedSegService(store)
            tomb_svc = ShorepowerTombstoneService(store)
            sw_svc = HarborAtomicSwitchService(store)

            sd1, td1 = _prepare_gen(store, seg_svc, tomb_svc, 1, "cfg1")
            sw_svc.stage_generation(1, "cfg1", sd1, td1)
            sw_svc.publish_generation(1, expected_lock_version=0)

            sd2, td2 = _prepare_gen(store, seg_svc, tomb_svc, 2, "cfg1")
            sw_svc.stage_generation(2, "cfg1", sd2, td2, parent_generation_id=1)
            sw_svc.publish_generation(2, expected_lock_version=1)

            g1 = sw_svc.get_generation(1)
            g2 = sw_svc.get_generation(2)
            self.assertEqual(g1.status, "SUPERSEDED")
            self.assertEqual(g2.status, "ACTIVE")

    def test_allocate_generation_id_is_strictly_monotonic(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            seg_svc = DraftInvertedSegService(store)
            tomb_svc = ShorepowerTombstoneService(store)
            sw_svc = HarborAtomicSwitchService(store)

            self.assertEqual(sw_svc.allocate_generation_id(), 1)
            sd1, td1 = _prepare_gen(store, seg_svc, tomb_svc, 1, "cfg1")
            sw_svc.stage_generation(1, "cfg1", sd1, td1)
            self.assertEqual(sw_svc.allocate_generation_id(), 2)


if __name__ == "__main__":
    unittest.main()
