"""End-to-end pipeline, CLI, HTTP API dispatch, and read-only container tests."""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from marina_berth_index.cli import main as cli_main
from marina_berth_index.core import ReasonCode
from marina_berth_index.pipeline import run_degraded_workflow, run_demo_workflow
from marina_berth_index.server import create_app


class TestE2EHarborPipeline(unittest.TestCase):
    """End-to-end integration tests across all 7 modules, CLI, and HTTP router."""

    def test_demo_workflow_end_to_end_with_sample_data(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_demo_workflow(state_dir=tmp)
            self.assertEqual(result["mode"], "demo")
            self.assertEqual(result["published_generation_id"], 1)
            self.assertTrue(result["emergency_recall"]["committed"])
            self.assertIn("A-02", result["tombstoned_during_recall"])
            self.assertTrue(result["rollback_receipt"]["committed"])
            self.assertEqual(result["rollback_receipt"]["to_generation_id"], 1)
            self.assertEqual(
                result["search_after_rollback_cache_status"],
                ReasonCode.CACHE_INVALIDATED_GEN_SWITCH,
            )
            self.assertTrue(result["reconciliation"]["verified"])

    def test_degraded_workflow_verifies_all_traps(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_degraded_workflow(state_dir=tmp)
            self.assertTrue(result["order_invariant_digest_match"])
            self.assertGreaterEqual(result["priority_conflicts_resolved"], 1)
            self.assertGreaterEqual(result["merged_adjacent_intervals"], 2)
            self.assertGreaterEqual(result["dredge_overlap_conflicts"], 1)
            self.assertTrue(result["stale_cas_rejected"])
            self.assertEqual(result["stale_cas_reason"], ReasonCode.STALE_GENERATION_CONFLICT)
            self.assertAlmostEqual(result["extreme_logits_prob_sum"], 1.0, places=6)
            self.assertEqual(result["empty_relevant_count"], 1)

    def test_cli_demo_and_degraded_subcommands(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            buf_demo = io.StringIO()
            with redirect_stdout(buf_demo):
                rc1 = cli_main(["--state-dir", tmp, "demo"])
            self.assertEqual(rc1, 0)
            demo_out = json.loads(buf_demo.getvalue())
            self.assertTrue(demo_out["reconciliation"]["verified"])

            buf_deg = io.StringIO()
            with redirect_stdout(buf_deg):
                rc2 = cli_main(["--state-dir", str(Path(tmp) / "deg"), "degraded"])
            self.assertEqual(rc2, 0)
            deg_out = json.loads(buf_deg.getvalue())
            self.assertTrue(deg_out["stale_cas_rejected"])

    def test_http_router_full_lifecycle(self) -> None:
        sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        deltas_doc = json.loads((sample_dir / "harbor_berth_deltas.json").read_text(encoding="utf-8"))
        dredge_doc = json.loads((sample_dir / "dredge_closure_notices.json").read_text(encoding="utf-8"))
        queries_doc = json.loads((sample_dir / "vessel_queries_eval.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(state_dir=tmp)

            st, health = app.dispatch("GET", "/healthz")
            self.assertEqual(st, 200)
            self.assertEqual(health["status"], "ok")

            st_routes, routes_doc = app.dispatch("GET", "/routes")
            self.assertEqual(st_routes, 200)
            self.assertGreaterEqual(len(routes_doc["routes"]), 10)

            st_pub, pub_doc = app.dispatch(
                "POST",
                "/api/v1/marina/index/publish",
                {"deltas": deltas_doc["deltas"], "notices": dredge_doc["notices"]},
            )
            self.assertEqual(st_pub, 200)
            gen1 = pub_doc["switch_result"]["active_generation_id"]

            st_search, search_doc = app.dispatch(
                "POST",
                "/api/v1/marina/search",
                queries_doc["queries"][0],
            )
            self.assertEqual(st_search, 200)
            self.assertGreaterEqual(len(search_doc["hits"]), 1)

            st_recall, recall_doc = app.dispatch(
                "POST",
                "/api/v1/marina/dredge/recall",
                dredge_doc["emergency_dredge_batch"],
            )
            self.assertEqual(st_recall, 200)
            self.assertTrue(recall_doc["committed"])

            st_rb, rb_doc = app.dispatch(
                "POST",
                "/api/v1/marina/rollback",
                {"target_generation_id": gen1, "reason": "Channel cleared"},
            )
            self.assertEqual(st_rb, 200)
            self.assertEqual(rb_doc["to_generation_id"], gen1)

            st_rec, rec_doc = app.dispatch("POST", "/api/v1/marina/reconcile", {})
            self.assertEqual(st_rec, 200)
            self.assertTrue(rec_doc["verified"])

    def test_http_router_conflict_and_error_codes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(state_dir=tmp)
            st_404, err_404 = app.dispatch("GET", "/api/v1/marina/unknown")
            self.assertEqual(st_404, 404)
            self.assertEqual(err_404["error"], "ROUTE_NOT_FOUND")

            st_400, err_400 = app.dispatch("POST", "/api/v1/marina/rollback", {"target_generation_id": 888})
            self.assertEqual(st_400, 400)
            self.assertEqual(err_400["error"], ReasonCode.ROLLBACK_TARGET_NOT_FOUND)

    def test_read_only_workdir_fallback_uses_tmp_state_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            old_env = os.environ.get("MARINA_STATE_DIR")
            os.environ["MARINA_STATE_DIR"] = str(Path(tmp) / "ro_state")
            try:
                res = run_demo_workflow()
                self.assertTrue(res["reconciliation"]["verified"])
                self.assertTrue((Path(tmp) / "ro_state" / "harbor_index.db").is_file())
            finally:
                if old_env is None:
                    os.environ.pop("MARINA_STATE_DIR", None)
                else:
                    os.environ["MARINA_STATE_DIR"] = old_env


def _write_delta(event_id: str, berth_id: str, draft: float) -> dict:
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


class TestHttpConcurrencyAndIdempotency(unittest.TestCase):
    """HTTP router coverage for idempotency, local unseal, and voided targets."""

    def test_publish_idempotency_retry_returns_same_generation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(state_dir=tmp)
            body = {"deltas": [_write_delta("E1", "A-01", 3.4)], "order_id": "PUB-1"}
            st1, doc1 = app.dispatch("POST", "/api/v1/marina/index/publish", body)
            st2, doc2 = app.dispatch("POST", "/api/v1/marina/index/publish", body)
            self.assertEqual(st1, 200)
            self.assertEqual(st2, 200)
            self.assertFalse(doc1["idempotent_replay"])
            self.assertTrue(doc2["idempotent_replay"])
            self.assertEqual(
                doc1["switch_result"]["active_generation_id"],
                doc2["switch_result"]["active_generation_id"],
            )

    def test_reused_order_id_with_different_body_conflicts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(state_dir=tmp)
            app.dispatch(
                "POST",
                "/api/v1/marina/index/publish",
                {"deltas": [_write_delta("E1", "A-01", 3.4)], "order_id": "DUP"},
            )
            st, err = app.dispatch(
                "POST",
                "/api/v1/marina/index/publish",
                {"deltas": [_write_delta("E2", "B-07", 4.0)], "order_id": "DUP"},
            )
            self.assertEqual(st, 409)
            self.assertEqual(err["error"], ReasonCode.IDEMPOTENCY_KEY_REUSED)

    def test_local_unseal_preserves_concurrent_increment_and_voids_recall(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            app = create_app(state_dir=tmp)
            app.dispatch(
                "POST",
                "/api/v1/marina/index/publish",
                {"deltas": [_write_delta("E1", "A-01", 3.4)]},
            )
            st_recall, recall = app.dispatch(
                "POST",
                "/api/v1/marina/dredge/recall",
                {
                    "recall_id": "RCL-HTTP",
                    "affected_berths": ["A-01"],
                    "closure_window": {"start_epoch": 1500, "end_epoch": 4500},
                    "reason": "silt",
                },
            )
            self.assertEqual(st_recall, 200)
            recall_gen = recall["to_generation_id"]

            # Concurrent berth increment after the recall.
            app.dispatch(
                "POST",
                "/api/v1/marina/index/publish",
                {"deltas": [_write_delta("E3", "B-07", 4.2)]},
            )

            st_rb, rb = app.dispatch(
                "POST",
                "/api/v1/marina/rollback",
                {"target_generation_id": 1, "reason": "lift recall"},
            )
            self.assertEqual(st_rb, 200)
            self.assertEqual(rb["unseal_scope"], "LOCAL_INCREMENTAL_UNSEAL")
            self.assertIn("B-07", rb["preserved_concurrent_berths"])
            self.assertIn("lock_version", rb)

            # The recall generation is now voided and cannot be re-selected.
            st_void, voided = app.dispatch(
                "POST",
                "/api/v1/marina/rollback",
                {"target_generation_id": recall_gen, "reason": "retry"},
            )
            self.assertEqual(st_void, 409)
            self.assertEqual(voided["error"], ReasonCode.ROLLBACK_TARGET_VOIDED)


if __name__ == "__main__":
    unittest.main()
