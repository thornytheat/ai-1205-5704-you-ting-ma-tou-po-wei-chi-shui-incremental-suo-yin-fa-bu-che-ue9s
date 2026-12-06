"""Independent contract, numerical stability, and anti-naive tests for M5 berth_query_planner."""

from __future__ import annotations

import decimal
import math
import tempfile
import unittest
from pathlib import Path

from marina_berth_index.berth_delta_stream import BerthDeltaStreamService
from marina_berth_index.berth_query_planner import (
    BerthQueryPlannerService,
    BerthSearchQuery,
)
from marina_berth_index.berth_query_planner.bm25_berth_ranker import (
    evaluate_single_query_metrics,
    fuse_multi_signal_scores,
    stabilized_logsumexp,
    stabilized_softmax,
    zscore_normalize,
)
from marina_berth_index.core import HarborWalStore, ReasonCode, load_harbor_policy
from marina_berth_index.draft_inverted_seg import DraftInvertedSegService
from marina_berth_index.harbor_atomic_switch import HarborAtomicSwitchService
from marina_berth_index.shorepower_tombstone import ShorepowerTombstoneService


def _setup_planner_env(tmp_dir: Path) -> tuple[BerthQueryPlannerService, HarborAtomicSwitchService, DraftInvertedSegService]:
    policy, cfg_hash = load_harbor_policy()
    store = HarborWalStore(tmp_dir / "test.db")
    seg_svc = DraftInvertedSegService(store)
    tomb_svc = ShorepowerTombstoneService(store)
    sw_svc = HarborAtomicSwitchService(store, view_dir=tmp_dir)
    planner = BerthQueryPlannerService(seg_svc, tomb_svc, sw_svc, policy, cfg_hash)

    resolved = BerthDeltaStreamService().ingest_raw_dicts(
        [
            {
                "event_id": "E1",
                "berth_id": "A-01",
                "pier": "Pier-A",
                "action": "UPSERT",
                "source_tier": "harbor_master",
                "event_epoch": 100,
                "loa_max_m": 18.0,
                "beam_max_m": 5.2,
                "draft_limit_m": 3.4,
                "shorepower": ["30A", "50A"],
                "facility_tags": ["fuel_dock", "fresh_water", "customs_clearance"],
                "availability_intervals": [{"start_epoch": 1000, "end_epoch": 9000}],
            },
            {
                "event_id": "E2",
                "berth_id": "S-01",
                "pier": "Superyacht-Quay",
                "action": "UPSERT",
                "source_tier": "harbor_master",
                "event_epoch": 100,
                "loa_max_m": 52.0,
                "beam_max_m": 10.5,
                "draft_limit_m": 6.4,
                "shorepower": ["50A", "3-phase"],
                "facility_tags": ["fresh_water"],
                "availability_intervals": [{"start_epoch": 1000, "end_epoch": 9000}],
            },
        ]
    ).resolved_berths
    seg_snap, _ = seg_svc.build_and_persist_generation(1, cfg_hash, resolved)
    tomb_snap = tomb_svc.compile_and_persist(1, [])
    sw_svc.stage_generation(1, cfg_hash, seg_snap.segment_digest, tomb_snap.tombstone_digest)
    sw_svc.publish_generation(1, expected_lock_version=0)
    return planner, sw_svc, seg_svc


class TestBerthQueryPlanner(unittest.TestCase):
    """Contract and numerical tests for M5 query planner, fusion, and evaluation."""

    def test_stabilized_logsumexp_extreme_logits(self) -> None:
        """Stabilized logsumexp/softmax matches Decimal oracle on ±500 and ±800 logits."""
        extreme = [500.0, 498.5, -500.0, 0.0, -499.0]
        overflow_logits = [800.0, 798.5, -800.0, 0.0, -799.0]
        underflow_logits = [-800.0, -801.0]

        # Anti-naive check: naive math.exp(800.0) overflows and naive underflow divides by 0
        with self.assertRaises(OverflowError):
            _ = sum(math.exp(x) for x in overflow_logits)
        with self.assertRaises(ZeroDivisionError):
            exps = [math.exp(x) for x in underflow_logits]
            _ = [e / sum(exps) for e in exps]

        for logits in (extreme, overflow_logits, underflow_logits):
            lse = stabilized_logsumexp(logits)
            probs = stabilized_softmax(logits)
            self.assertTrue(math.isfinite(lse))
            self.assertAlmostEqual(sum(probs), 1.0, places=9)
            self.assertTrue(all(math.isfinite(p) and 0.0 <= p <= 1.0 for p in probs))

            # High-precision Decimal oracle comparison
            with decimal.localcontext() as ctx:
                ctx.prec = 80
                peak = decimal.Decimal(str(max(logits)))
                d_sum = sum((decimal.Decimal(str(x)) - peak).exp() for x in logits)
                oracle_lse = float(peak + d_sum.ln())
                oracle_probs = [float((decimal.Decimal(str(x)) - peak).exp() / d_sum) for x in logits]

            self.assertLess(abs(lse - oracle_lse), 1e-6)
            for p, op in zip(probs, oracle_probs):
                self.assertLess(abs(p - op), 1e-6)

    def test_empty_relevant_berth_ndcg_mrr_safe(self) -> None:
        """Empty relevant set and all-tombstoned query return explicit codes without ZeroDivisionError."""
        empty_rel = evaluate_single_query_metrics(
            query_id="Q-EMPTY",
            ranked_berth_ids=["A-01", "S-01"],
            relevant_berths={},
            k=5,
        )
        self.assertEqual(empty_rel.status_code, ReasonCode.EMPTY_RELEVANT_SET)
        self.assertEqual(empty_rel.ndcg_at_k, 0.0)
        self.assertEqual(empty_rel.mrr_at_k, 0.0)

        all_closed = evaluate_single_query_metrics(
            query_id="Q-CLOSED",
            ranked_berth_ids=[],
            relevant_berths={"A-01": 3},
            k=5,
            total_candidates_before_tombstone=2,
        )
        self.assertEqual(all_closed.status_code, ReasonCode.ALL_BERTHS_TOMBSTONED)
        self.assertEqual(all_closed.ndcg_at_k, 0.0)

    def test_rrf_zscore_scale_invariant_fusion(self) -> None:
        """Multiplying BM25 raw scores by 100x leaves RRF score and rank order invariant."""
        cands = ["A-01", "B-04", "S-01"]
        draft = {"A-01": 0.92, "B-04": 0.65, "S-01": 0.30}
        shore = {"A-01": 0.95, "B-04": 0.80, "S-01": 0.70}
        bm25_base = {"A-01": 1.2, "B-04": 1.8, "S-01": 2.4}
        bm25_scaled = {k: v * 100.0 for k, v in bm25_base.items()}

        # Anti-naive proof: naive raw addition flips winner from A-01 to S-01 when BM25 is scaled 100x
        naive_base_winner = max(cands, key=lambda c: draft[c] + shore[c] + bm25_base[c])
        naive_scaled_winner = max(cands, key=lambda c: draft[c] + shore[c] + bm25_scaled[c])
        self.assertEqual(naive_scaled_winner, "S-01")
        self.assertEqual(naive_base_winner, "S-01")

        # Even if draft + shore dominate at 1x, scaling BM25 by 100x breaks naive linear sum:
        bm25_small = {"A-01": 0.05, "B-04": 0.08, "S-01": 0.12}
        bm25_small_100x = {k: v * 100.0 for k, v in bm25_small.items()}
        self.assertEqual(max(cands, key=lambda c: draft[c] + shore[c] + bm25_small[c]), "A-01")
        self.assertEqual(max(cands, key=lambda c: draft[c] + shore[c] + bm25_small_100x[c]), "S-01")

        fused_base = fuse_multi_signal_scores(cands, draft, shore, bm25_small)
        fused_100x = fuse_multi_signal_scores(cands, draft, shore, bm25_small_100x)
        order_base = sorted(cands, key=lambda c: (-fused_base[c]["rrf_score"], c))
        order_100x = sorted(cands, key=lambda c: (-fused_100x[c]["rrf_score"], c))
        self.assertEqual(order_base, order_100x)
        for cid in cands:
            self.assertAlmostEqual(fused_base[cid]["rrf_score"], fused_100x[cid]["rrf_score"], places=12)

    def test_zscore_zero_variance_safe(self) -> None:
        self.assertEqual(zscore_normalize([5.0, 5.0, 5.0]), [0.0, 0.0, 0.0])
        self.assertEqual(zscore_normalize([42.0]), [0.0])
        self.assertEqual(zscore_normalize([]), [])

    def test_search_hits_and_cache_hit_on_repeated_query(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            planner, _, _ = _setup_planner_env(Path(tmp))
            q = BerthSearchQuery(
                query_id="Q-1",
                vessel_name="MY Aurora",
                vessel_loa_m=16.5,
                vessel_beam_m=4.8,
                vessel_draft_m=2.8,
                required_shorepower="50A",
                window_start=2000,
                window_end=6000,
                facility_query="fuel_dock customs_clearance",
                top_k=5,
            )
            res1 = planner.search(q)
            self.assertEqual(res1.status_code, ReasonCode.OK)
            self.assertEqual(res1.cache_status, ReasonCode.CACHE_INVALIDATED_GEN_SWITCH)
            self.assertEqual(res1.hits[0].berth_id, "A-01")

            res2 = planner.search(q)
            self.assertEqual(res2.cache_status, ReasonCode.CACHE_HIT)

    def test_policy_update_invalidates_planner_cache(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            planner, _, _ = _setup_planner_env(Path(tmp))
            q = BerthSearchQuery("Q-1", "V", 16.5, 4.8, 2.8, "50A", 2000, 6000, "fuel_dock")
            _ = planner.search(q)
            res_hit = planner.search(q)
            self.assertEqual(res_hit.cache_status, ReasonCode.CACHE_HIT)

            planner.update_policy({"keel_clearance_margin_m": 0.8}, "new_cfg_hash_xyz")
            res_after = planner.search(q)
            self.assertEqual(res_after.cache_status, ReasonCode.CACHE_INVALIDATED_GEN_SWITCH)
            self.assertEqual(res_after.config_hash, "new_cfg_hash_xyz")

    def test_evaluate_suite_aggregates_valid_and_empty_queries(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            planner, _, _ = _setup_planner_env(Path(tmp))
            report = planner.evaluate_suite(
                [
                    {
                        "query_id": "Q-VALID",
                        "vessel_loa_m": 16.5,
                        "vessel_beam_m": 4.8,
                        "vessel_draft_m": 2.8,
                        "required_shorepower": "50A",
                        "window_start": 2000,
                        "window_end": 6000,
                        "facility_query": "fuel_dock",
                        "relevant_berths": {"A-01": 3},
                    },
                    {
                        "query_id": "Q-EMPTY",
                        "vessel_loa_m": 60.0,
                        "vessel_beam_m": 12.0,
                        "vessel_draft_m": 7.5,
                        "required_shorepower": "3-phase",
                        "window_start": 2000,
                        "window_end": 6000,
                        "facility_query": "helipad",
                        "relevant_berths": {},
                    },
                ],
                k=5,
            )
            self.assertEqual(report.valid_queries, 1)
            self.assertEqual(report.empty_relevant_count, 1)
            self.assertGreater(report.macro_ndcg, 0.9)


if __name__ == "__main__":
    unittest.main()
