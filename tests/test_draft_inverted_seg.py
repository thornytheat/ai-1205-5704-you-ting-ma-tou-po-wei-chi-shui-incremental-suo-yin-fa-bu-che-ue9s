"""Independent contract tests for M2 draft_inverted_seg."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from marina_berth_index.berth_delta_stream import BerthDeltaStreamService
from marina_berth_index.core import HarborWalStore, ReasonCode
from marina_berth_index.draft_inverted_seg import DraftInvertedSegService


def _sample_resolved(berths: list[dict]) -> dict:
    return BerthDeltaStreamService().ingest_raw_dicts(berths).resolved_berths


class TestDraftInvertedSeg(unittest.TestCase):
    """Contract tests for M2 incremental inverted segment building and cache invalidation."""

    def test_generation_config_cache_invalidation(self) -> None:
        """Publishing new generation or config_hash invalidates cached segment reader."""
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            seg_svc = DraftInvertedSegService(store)
            resolved_1 = _sample_resolved(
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
                        "draft_limit_m": 3.5,
                        "shorepower": ["50A"],
                        "facility_tags": ["fuel_dock"],
                        "availability_intervals": [{"start_epoch": 1000, "end_epoch": 5000}],
                    }
                ]
            )
            snap1, rep1 = seg_svc.build_and_persist_generation(
                generation_id=1,
                config_hash="cfg_v1",
                resolved_berths=resolved_1,
            )
            self.assertEqual(rep1.cache_status, ReasonCode.CACHE_INVALIDATED_GEN_SWITCH)
            self.assertEqual(seg_svc.cache_invalidation_count, 0)

            loaded_again = seg_svc.load_generation_snapshot(1, expected_config_hash="cfg_v1")
            self.assertIsNotNone(loaded_again)
            self.assertEqual(seg_svc.cache_hit_count, 1)

            # Mutating config_hash forces invalidation even on same generation
            mismatch = seg_svc.load_generation_snapshot(1, expected_config_hash="cfg_v2")
            self.assertIsNone(mismatch)
            self.assertEqual(seg_svc.cache_invalidation_count, 1)

            # Building gen 2 with updated draft invalidates prior key
            resolved_2 = _sample_resolved(
                [
                    {
                        "event_id": "E2",
                        "berth_id": "A-01",
                        "pier": "Pier-A",
                        "action": "UPSERT",
                        "source_tier": "harbor_master",
                        "event_epoch": 200,
                        "loa_max_m": 20.0,
                        "beam_max_m": 5.5,
                        "draft_limit_m": 4.2,
                        "shorepower": ["50A"],
                        "facility_tags": ["fuel_dock"],
                        "availability_intervals": [{"start_epoch": 1000, "end_epoch": 5000}],
                    }
                ]
            )
            snap2, _ = seg_svc.build_and_persist_generation(
                generation_id=2,
                config_hash="cfg_v2",
                resolved_berths=resolved_2,
                base_generation_id=1,
            )
            self.assertNotEqual(snap1.segment_digest, snap2.segment_digest)
            self.assertEqual(snap2.docs["A-01"].draft_limit_m, 4.2)

    def test_incremental_upsert_and_delete_preserves_unmodified_berths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            seg_svc = DraftInvertedSegService(store)
            b1 = _sample_resolved(
                [
                    {
                        "event_id": "E1",
                        "berth_id": "A-01",
                        "pier": "Pier-A",
                        "action": "UPSERT",
                        "source_tier": "harbor_master",
                        "event_epoch": 100,
                        "loa_max_m": 18.0,
                        "beam_max_m": 5.0,
                        "draft_limit_m": 3.2,
                        "shorepower": ["30A"],
                        "facility_tags": ["fresh_water"],
                        "availability_intervals": [{"start_epoch": 100, "end_epoch": 500}],
                    },
                    {
                        "event_id": "E2",
                        "berth_id": "B-02",
                        "pier": "Pier-B",
                        "action": "UPSERT",
                        "source_tier": "harbor_master",
                        "event_epoch": 100,
                        "loa_max_m": 30.0,
                        "beam_max_m": 7.5,
                        "draft_limit_m": 5.0,
                        "shorepower": ["3-phase"],
                        "facility_tags": ["crane_lift"],
                        "availability_intervals": [{"start_epoch": 100, "end_epoch": 500}],
                    },
                ]
            )
            seg_svc.build_and_persist_generation(1, "cfg1", b1)
            snap2, rep2 = seg_svc.build_and_persist_generation(
                generation_id=2,
                config_hash="cfg1",
                resolved_berths={},
                deleted_berth_ids=("A-01",),
                base_generation_id=1,
            )
            self.assertEqual(rep2.total_berths, 1)
            self.assertNotIn("A-01", snap2.docs)
            self.assertIn("B-02", snap2.docs)

    def test_physical_dimension_and_shorepower_filtering(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            seg_svc = DraftInvertedSegService(store)
            resolved = _sample_resolved(
                [
                    {
                        "event_id": "E1",
                        "berth_id": "A-01",
                        "pier": "Pier-A",
                        "action": "UPSERT",
                        "source_tier": "harbor_master",
                        "event_epoch": 100,
                        "loa_max_m": 16.0,
                        "beam_max_m": 4.5,
                        "draft_limit_m": 2.6,
                        "shorepower": ["30A"],
                        "facility_tags": ["fresh_water"],
                        "availability_intervals": [{"start_epoch": 100, "end_epoch": 500}],
                    },
                    {
                        "event_id": "E2",
                        "berth_id": "C-01",
                        "pier": "Pier-C",
                        "action": "UPSERT",
                        "source_tier": "harbor_master",
                        "event_epoch": 100,
                        "loa_max_m": 26.0,
                        "beam_max_m": 6.8,
                        "draft_limit_m": 4.5,
                        "shorepower": ["50A", "3-phase"],
                        "facility_tags": ["fuel_dock"],
                        "availability_intervals": [{"start_epoch": 100, "end_epoch": 500}],
                    },
                ]
            )
            snap, _ = seg_svc.build_and_persist_generation(1, "cfg1", resolved)
            hits = seg_svc.filter_berth_candidates(
                snap,
                min_draft_m=3.8,
                min_loa_m=22.0,
                min_beam_m=6.0,
                required_shorepower="3-phase",
            )
            self.assertEqual(hits, ["C-01"])

    def test_draft_bucket_quantization_boundaries(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            seg_svc = DraftInvertedSegService(store)
            resolved = _sample_resolved(
                [
                    {
                        "event_id": "E1",
                        "berth_id": "B-01",
                        "pier": "Pier-B",
                        "action": "UPSERT",
                        "source_tier": "dock_sensor",
                        "event_epoch": 100,
                        "loa_max_m": 19.0,
                        "beam_max_m": 5.1,
                        "draft_limit_m": 3.49,
                        "shorepower": ["30A"],
                        "facility_tags": ["wifi_fiber"],
                        "availability_intervals": [{"start_epoch": 100, "end_epoch": 500}],
                    }
                ]
            )
            snap, _ = seg_svc.build_and_persist_generation(1, "cfg1", resolved, draft_bucket_step_m=0.5)
            self.assertEqual(snap.docs["B-01"].draft_bucket, "draft:3.00-3.50")
            self.assertIn("B-01", snap.draft_postings["draft:3.00-3.50"])

    def test_facility_term_postings_and_avg_doc_len(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            seg_svc = DraftInvertedSegService(store)
            resolved = _sample_resolved(
                [
                    {
                        "event_id": "E1",
                        "berth_id": "S-01",
                        "pier": "Superyacht-Quay",
                        "action": "UPSERT",
                        "source_tier": "harbor_master",
                        "event_epoch": 100,
                        "loa_max_m": 48.0,
                        "beam_max_m": 9.8,
                        "draft_limit_m": 6.0,
                        "shorepower": ["3-phase"],
                        "facility_tags": ["fuel_dock", "customs_clearance"],
                        "availability_intervals": [{"start_epoch": 100, "end_epoch": 500}],
                    }
                ]
            )
            snap, _ = seg_svc.build_and_persist_generation(1, "cfg1", resolved)
            self.assertIn("fuel_dock", snap.facility_postings)
            self.assertEqual(snap.facility_postings["fuel_dock"]["S-01"], 1)
            self.assertGreater(snap.avg_doc_len, 0.0)

    def test_cache_telemetry_reflects_hits_and_invalidations(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "test.db")
            seg_svc = DraftInvertedSegService(store)
            resolved = _sample_resolved(
                [
                    {
                        "event_id": "E1",
                        "berth_id": "A-01",
                        "pier": "Pier-A",
                        "action": "UPSERT",
                        "source_tier": "harbor_master",
                        "event_epoch": 100,
                        "loa_max_m": 18.0,
                        "beam_max_m": 5.0,
                        "draft_limit_m": 3.0,
                        "shorepower": ["30A"],
                        "facility_tags": ["fresh_water"],
                        "availability_intervals": [{"start_epoch": 100, "end_epoch": 500}],
                    }
                ]
            )
            snap, _ = seg_svc.build_and_persist_generation(1, "cfg1", resolved)
            seg_svc.filter_berth_candidates(snap, 2.0, 12.0, 4.0)
            telem = seg_svc.get_cache_telemetry()
            self.assertEqual(telem["active_key"][0], 1)
            self.assertGreaterEqual(telem["hit_count"], 1)


if __name__ == "__main__":
    unittest.main()
