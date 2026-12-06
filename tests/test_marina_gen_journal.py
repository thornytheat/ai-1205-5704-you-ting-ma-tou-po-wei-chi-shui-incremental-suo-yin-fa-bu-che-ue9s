"""Independent contract tests for M7 marina_gen_journal."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from marina_berth_index.berth_delta_stream import BerthDeltaStreamService
from marina_berth_index.berth_query_planner.contracts import EvalSuiteReport
from marina_berth_index.core import HarborWalStore, ReasonCode
from marina_berth_index.draft_inverted_seg import DraftInvertedSegService
from marina_berth_index.dredge_recall_rollback.contracts import RollbackReceipt
from marina_berth_index.harbor_atomic_switch import HarborAtomicSwitchService
from marina_berth_index.marina_gen_journal import MarinaGenJournalService
from marina_berth_index.shorepower_tombstone import ShorepowerTombstoneService


class TestMarinaGenJournal(unittest.TestCase):
    """Contract tests for M7 chained audit journal and four-way reconciliation."""

    def test_chained_publish_and_rollback_receipts_verify_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            store = HarborWalStore(state_dir / "test.db")
            seg_svc = DraftInvertedSegService(store)
            tomb_svc = ShorepowerTombstoneService(store)
            sw_svc = HarborAtomicSwitchService(store, view_dir=state_dir)
            journal = MarinaGenJournalService(store, export_dir=state_dir)

            resolved = BerthDeltaStreamService().ingest_raw_dicts(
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
            s1, _ = seg_svc.build_and_persist_generation(1, "cfg1", resolved)
            t1 = tomb_svc.compile_and_persist(1, [])
            sw_svc.stage_generation(1, "cfg1", s1.segment_digest, t1.tombstone_digest)
            sw_res = sw_svc.publish_generation(1, expected_lock_version=0)

            journal.log_publish(sw_res, "batch_d1", s1.segment_digest, t1.tombstone_digest)
            journal.log_rollback_receipt(
                RollbackReceipt(
                    receipt_id="RBT-TEST-1",
                    operation_kind="GENERATION_ROLLBACK",
                    committed=True,
                    reason_code=ReasonCode.ROLLBACK_COMMITTED,
                    from_generation_id=2,
                    to_generation_id=1,
                    config_hash="cfg1",
                    segment_digest=s1.segment_digest,
                    tombstone_digest=t1.tombstone_digest,
                    lock_version=2,
                    operator_id="harbor_control",
                    reason="Test rollback",
                    receipt_digest="abcd1234",
                )
            )
            valid, errs = journal.verify_chain()
            self.assertTrue(valid, msg=str(errs))
            self.assertEqual(len(journal.list_entries()), 2)

    def test_ledger_json_atomically_exported(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            store = HarborWalStore(state_dir / "test.db")
            journal = MarinaGenJournalService(store, export_dir=state_dir)
            journal.log_evaluation(
                EvalSuiteReport(
                    generation_id=1,
                    config_hash="cfg1",
                    k=5,
                    total_queries=2,
                    valid_queries=1,
                    empty_relevant_count=1,
                    tombstoned_empty_count=0,
                    macro_ndcg=0.95,
                    macro_mrr=1.0,
                    macro_recall=1.0,
                    per_query=(),
                )
            )
            ledger_file = state_dir / "generation_journal_ledger.json"
            self.assertTrue(ledger_file.is_file())
            doc = json.loads(ledger_file.read_text(encoding="utf-8"))
            self.assertEqual(doc["entry_count"], 1)
            self.assertTrue(doc["chain_valid"])

    def test_tampered_journal_entry_fails_chain_verification(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            store = HarborWalStore(state_dir / "test.db")
            journal = MarinaGenJournalService(store, export_dir=state_dir)
            journal.log_evaluation(
                EvalSuiteReport(1, "cfg1", 5, 1, 1, 0, 0, 1.0, 1.0, 1.0, ())
            )
            with store.connect() as conn:
                conn.execute(
                    "UPDATE harbor_journal_entries SET digest = 'tampered_digest' WHERE seq_id = 1;"
                )
            valid, errs = journal.verify_chain()
            self.assertFalse(valid)
            self.assertTrue(any("digest_mismatch" in e for e in errs))

    def test_reconcile_generation_passes_when_four_checks_hold(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            store = HarborWalStore(state_dir / "test.db")
            seg_svc = DraftInvertedSegService(store)
            tomb_svc = ShorepowerTombstoneService(store)
            sw_svc = HarborAtomicSwitchService(store, view_dir=state_dir)
            journal = MarinaGenJournalService(store, export_dir=state_dir)

            resolved = BerthDeltaStreamService().ingest_raw_dicts(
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
            s1, _ = seg_svc.build_and_persist_generation(1, "cfg1", resolved)
            t1 = tomb_svc.compile_and_persist(1, [])
            sw_svc.stage_generation(1, "cfg1", s1.segment_digest, t1.tombstone_digest)
            sw_res = sw_svc.publish_generation(1, expected_lock_version=0)
            journal.log_publish(sw_res, "batch_1", s1.segment_digest, t1.tombstone_digest)

            rec = journal.reconcile_generation(
                total_indexed_berths=1,
                tombstoned_berths_count=0,
                open_berths_count=1,
            )
            self.assertTrue(rec.verified)
            self.assertEqual(rec.reason_code, ReasonCode.RECONCILE_VERIFIED)
            self.assertTrue(all(rec.checks.values()))

    def test_reconcile_detects_berth_conservation_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            store = HarborWalStore(state_dir / "test.db")
            seg_svc = DraftInvertedSegService(store)
            tomb_svc = ShorepowerTombstoneService(store)
            sw_svc = HarborAtomicSwitchService(store, view_dir=state_dir)
            journal = MarinaGenJournalService(store, export_dir=state_dir)

            resolved = BerthDeltaStreamService().ingest_raw_dicts(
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
            s1, _ = seg_svc.build_and_persist_generation(1, "cfg1", resolved)
            t1 = tomb_svc.compile_and_persist(1, [])
            sw_svc.stage_generation(1, "cfg1", s1.segment_digest, t1.tombstone_digest)
            sw_res = sw_svc.publish_generation(1, expected_lock_version=0)
            journal.log_publish(sw_res, "batch_1", s1.segment_digest, t1.tombstone_digest)

            rec = journal.reconcile_generation(
                total_indexed_berths=5,
                tombstoned_berths_count=1,
                open_berths_count=2,
            )
            self.assertFalse(rec.verified)
            self.assertEqual(rec.reason_code, ReasonCode.RECONCILE_MISMATCH)
            self.assertFalse(rec.checks["berth_conservation"])

    def test_empty_journal_chain_is_valid(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = HarborWalStore(Path(tmp) / "empty.db")
            journal = MarinaGenJournalService(store, export_dir=Path(tmp))
            valid, errs = journal.verify_chain()
            self.assertTrue(valid)
            self.assertEqual(errs, [])


if __name__ == "__main__":
    unittest.main()
