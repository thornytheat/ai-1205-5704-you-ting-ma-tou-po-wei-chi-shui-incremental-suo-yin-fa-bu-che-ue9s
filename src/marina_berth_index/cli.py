"""Command-line interface for marina_berth_index operations and diagnostics."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .pipeline import MarinaIndexEngine, run_degraded_workflow, run_demo_workflow


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="marina-berth-index",
        description="Marina berth draft incremental index publisher and dredge rollback CLI",
    )
    parser.add_argument("--state-dir", default=None, help="Writable directory for SQLite WAL and receipts")
    parser.add_argument("--policy-path", default=None, help="Optional harbor_policy.json override")

    sub = parser.add_subparsers(dest="command", required=True)

    demo_p = sub.add_parser("demo", help="Run full publish -> recall -> rollback -> reconcile demo")
    demo_p.add_argument("--sample-dir", default=None, help="Directory containing sample JSON datasets")

    deg_p = sub.add_parser("degraded", help="Run degraded edge-case verification workflow")
    deg_p.add_argument("--sample-dir", default=None, help="Directory containing sample JSON datasets")

    pub_p = sub.add_parser("publish", help="Ingest berth deltas and dredge notices into a new generation")
    pub_p.add_argument("--deltas-file", required=True, help="JSON file with berth deltas")
    pub_p.add_argument("--notices-file", default=None, help="Optional JSON file with dredge notices")

    search_p = sub.add_parser("search", help="Search open berths against active generation")
    search_p.add_argument("--loa", type=float, required=True)
    search_p.add_argument("--beam", type=float, required=True)
    search_p.add_argument("--draft", type=float, required=True)
    search_p.add_argument("--shorepower", default="50A")
    search_p.add_argument("--window-start", type=int, required=True)
    search_p.add_argument("--window-end", type=int, required=True)
    search_p.add_argument("--facility", default="")
    search_p.add_argument("--top-k", type=int, default=5)

    rb_p = sub.add_parser("rollback", help="Roll back active generation to target generation ID")
    rb_p.add_argument("--target-gen", type=int, required=True)
    rb_p.add_argument("--reason", default="Manual harbor control rollback")
    rb_p.add_argument("--expected-lock-version", type=int, default=None)

    rec_p = sub.add_parser("reconcile", help="Run four-way consistency reconciliation")
    rec_p.add_argument("--window-start", type=int, default=1764910800)
    rec_p.add_argument("--window-end", type=int, default=1764925200)

    sub.add_parser("inspect", help="Inspect current active pointer, generations, and journal chain")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    result: dict[str, Any]
    if args.command == "demo":
        result = run_demo_workflow(state_dir=args.state_dir, sample_dir=args.sample_dir)
    elif args.command == "degraded":
        result = run_degraded_workflow(state_dir=args.state_dir, sample_dir=args.sample_dir)
    else:
        engine = MarinaIndexEngine(state_dir=args.state_dir, policy_path=args.policy_path)
        if args.command == "publish":
            deltas_doc = json.loads(Path(args.deltas_file).read_text(encoding="utf-8"))
            deltas = deltas_doc.get("deltas", deltas_doc if isinstance(deltas_doc, list) else [])
            notices: list[dict[str, Any]] = []
            if args.notices_file:
                notices_doc = json.loads(Path(args.notices_file).read_text(encoding="utf-8"))
                notices = notices_doc.get("notices", notices_doc if isinstance(notices_doc, list) else [])
            result = engine.publish_delta_batch(raw_deltas=deltas, raw_notices=notices)
        elif args.command == "search":
            result = engine.search_berths(
                {
                    "query_id": "CLI-QUERY",
                    "vessel_name": "CLI Vessel",
                    "vessel_loa_m": args.loa,
                    "vessel_beam_m": args.beam,
                    "vessel_draft_m": args.draft,
                    "required_shorepower": args.shorepower,
                    "window_start": args.window_start,
                    "window_end": args.window_end,
                    "facility_query": args.facility,
                    "top_k": args.top_k,
                }
            )
        elif args.command == "rollback":
            result = engine.rollback(
                target_generation_id=args.target_gen,
                reason=args.reason,
                expected_lock_version=args.expected_lock_version,
            )
        elif args.command == "reconcile":
            result = engine.reconcile(window_start=args.window_start, window_end=args.window_end)
        elif args.command == "inspect":
            result = engine.get_state_summary()
        else:
            parser.error(f"Unknown command {args.command}")
            return 2

    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
