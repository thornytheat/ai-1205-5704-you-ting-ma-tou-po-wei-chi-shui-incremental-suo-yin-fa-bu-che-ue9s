"""Independent contract and edge-case tests for M1 berth_delta_stream."""

from __future__ import annotations

import random
import unittest

from marina_berth_index.berth_delta_stream import (
    BerthDeltaEvent,
    BerthDeltaStreamService,
    HalfOpenInterval,
)
from marina_berth_index.core import ReasonCode


def _make_event(
    event_id: str,
    berth_id: str = "A-01",
    source_tier: str = "harbor_master",
    event_epoch: int = 1764900100,
    sequence_no: int = 1,
    draft_limit_m: float = 3.5,
    intervals: tuple[HalfOpenInterval, ...] = (HalfOpenInterval(1764907200, 1764921600),),
) -> BerthDeltaEvent:
    return BerthDeltaEvent(
        event_id=event_id,
        berth_id=berth_id,
        pier="Pier-A",
        action="UPSERT",
        source_tier=source_tier,
        event_epoch=event_epoch,
        sequence_no=sequence_no,
        loa_max_m=20.0,
        beam_max_m=5.5,
        draft_limit_m=draft_limit_m,
        shorepower=("50A", "30A"),
        facility_tags=("fresh_water", "fuel_dock"),
        availability_intervals=intervals,
        berth_fee_cny_hr=450.0,
    )


class TestBerthDeltaStream(unittest.TestCase):
    """Contract tests for M1 berth delta stream priority and interval semantics."""

    def test_priority_conflict_order_invariant(self) -> None:
        """Shuffling conflicting multi-source deltas yields identical resolved state."""
        svc = BerthDeltaStreamService()
        events = [
            _make_event("E-LOW", source_tier="telemetry_sync", event_epoch=1764900900, draft_limit_m=2.1),
            _make_event("E-MID", source_tier="dock_sensor", event_epoch=1764900500, draft_limit_m=3.1),
            _make_event("E-HIGH", source_tier="harbor_master", event_epoch=1764900100, draft_limit_m=3.8),
        ]
        baseline = svc.ingest_events(events)
        rng = random.Random(42)
        for _ in range(5):
            shuffled = list(events)
            rng.shuffle(shuffled)
            current = svc.ingest_events(shuffled)
            self.assertEqual(current.batch_digest, baseline.batch_digest)
            self.assertEqual(current.resolved_berths["A-01"].winning_event_id, "E-HIGH")
            self.assertEqual(current.resolved_berths["A-01"].draft_limit_m, 3.8)
        self.assertEqual(len(baseline.conflicts), 2)
        self.assertEqual(baseline.conflicts[0].reason_code, ReasonCode.PRIORITY_CONFLICT_RESOLVED)

    def test_half_open_availability_intervals(self) -> None:
        """Adjacent [start, end) intervals merge without boundary double-counting."""
        svc = BerthDeltaStreamService()
        iv1 = HalfOpenInterval(1764907200, 1764921600)
        iv2 = HalfOpenInterval(1764921600, 1764936000)
        self.assertFalse(iv1.overlaps(iv2))
        self.assertTrue(iv1.touches_or_overlaps(iv2))

        summary = svc.compute_merged_availability([iv2, iv1])
        self.assertEqual(len(summary["intervals"]), 1)
        self.assertEqual(summary["total_available_seconds"], 28800)
        self.assertEqual(summary["merged_count"], 1)

        ev = _make_event("E-ADJ", intervals=(iv1, iv2))
        res = svc.ingest_events([ev])
        self.assertEqual(res.resolved_berths["A-01"].total_available_seconds, 28800)
        self.assertEqual(res.merged_adjacent_intervals, 1)

    def test_shorepower_canonical_ordering(self) -> None:
        svc = BerthDeltaStreamService()
        res = svc.ingest_raw_dicts(
            [
                {
                    "event_id": "E-SP",
                    "berth_id": "C-02",
                    "pier": "Pier-C",
                    "action": "UPSERT",
                    "source_tier": "dock_sensor",
                    "event_epoch": 1764900100,
                    "loa_max_m": 25.0,
                    "beam_max_m": 6.5,
                    "draft_limit_m": 4.2,
                    "shorepower": ["3-phase", "30A", "50A", "30A"],
                    "facility_tags": ["Pump_Out", "Fuel_Dock"],
                    "availability_intervals": [{"start_epoch": 100, "end_epoch": 500}],
                }
            ]
        )
        self.assertEqual(res.resolved_berths["C-02"].shorepower, ("30A", "50A", "3-phase"))
        self.assertEqual(res.resolved_berths["C-02"].facility_tags, ("fuel_dock", "pump_out"))

    def test_delete_action_emits_deleted_berth_ids(self) -> None:
        svc = BerthDeltaStreamService()
        res = svc.ingest_raw_dicts(
            [
                {
                    "event_id": "E-DEL-1",
                    "berth_id": "B-09",
                    "pier": "Pier-B",
                    "action": "DELETE",
                    "source_tier": "harbor_master",
                    "event_epoch": 1764900300,
                }
            ]
        )
        self.assertEqual(res.deleted_berth_ids, ("B-09",))
        self.assertNotIn("B-09", res.resolved_berths)

    def test_rejects_invalid_zero_length_or_inverted_intervals(self) -> None:
        svc = BerthDeltaStreamService()
        bad_ev = _make_event("E-BAD", intervals=(HalfOpenInterval(1000, 1000),))
        res = svc.ingest_events([bad_ev])
        self.assertEqual(len(res.resolved_berths), 0)
        self.assertEqual(len(res.rejected_events), 1)
        self.assertEqual(res.rejected_events[0]["reason_code"], ReasonCode.INVALID_INTERVAL)

    def test_rejects_non_positive_dimensions_and_malformed_dicts(self) -> None:
        svc = BerthDeltaStreamService()
        res = svc.ingest_raw_dicts(
            [
                {
                    "event_id": "E-ZERO-DRAFT",
                    "berth_id": "D-01",
                    "action": "UPSERT",
                    "event_epoch": 1764900000,
                    "loa_max_m": 15.0,
                    "beam_max_m": 4.0,
                    "draft_limit_m": 0.0,
                },
                {"event_id": "E-MISSING-EPOCH", "berth_id": "D-02"},
            ]
        )
        self.assertEqual(len(res.rejected_events), 2)
        reasons = {r["event_id"]: r["reason_code"] for r in res.rejected_events}
        self.assertEqual(reasons["E-ZERO-DRAFT"], "NON_POSITIVE_DIMENSIONS")
        self.assertTrue(reasons["E-MISSING-EPOCH"].startswith("MALFORMED_EVENT:"))


if __name__ == "__main__":
    unittest.main()
