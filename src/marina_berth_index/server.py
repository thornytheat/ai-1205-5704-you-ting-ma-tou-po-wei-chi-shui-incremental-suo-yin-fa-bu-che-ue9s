"""Standard-library ThreadingHTTPServer JSON API for marina_berth_index."""

from __future__ import annotations

import argparse
import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .core import MarinaIndexError, ReasonCode
from .pipeline import MarinaIndexEngine

ROUTE_TABLE: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "description": "Service liveness and active generation probe"},
    {"method": "GET", "path": "/routes", "description": "List all registered HTTP API routes"},
    {"method": "GET", "path": "/api/v1/marina/state", "description": "Inspect active pointer, generations, and cache"},
    {"method": "GET", "path": "/api/v1/marina/journal", "description": "List chained audit receipts"},
    {"method": "POST", "path": "/api/v1/marina/deltas/ingest", "description": "Resolve berth delta priorities and intervals"},
    {"method": "POST", "path": "/api/v1/marina/index/publish", "description": "Build incremental segment & atomic switch (optional order_id idempotency key)"},
    {"method": "POST", "path": "/api/v1/marina/tombstones/compile", "description": "Compile dredge closure tombstones"},
    {"method": "POST", "path": "/api/v1/marina/search", "description": "Search open berths with draft/shorepower/BM25"},
    {"method": "POST", "path": "/api/v1/marina/evaluate", "description": "Run offline NDCG/MRR retrieval evaluation"},
    {"method": "POST", "path": "/api/v1/marina/dredge/recall", "description": "Issue emergency dredge closure recall generation (idempotent on recall_id/order_id)"},
    {"method": "POST", "path": "/api/v1/marina/rollback", "description": "Roll back active generation via CAS with system-adjudicated unseal scope (optional order_id)"},
    {"method": "POST", "path": "/api/v1/marina/reconcile", "description": "Run four-way harbor state reconciliation"},
]


class MarinaRouter:
    """Pure in-process HTTP router usable directly in tests without binding a TCP socket."""

    def __init__(
        self,
        state_dir: str | Path | None = None,
        policy_path: str | Path | None = None,
    ) -> None:
        self.engine = MarinaIndexEngine(state_dir=state_dir, policy_path=policy_path)

    def dispatch(
        self,
        method: str,
        raw_path: str,
        payload: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        path = urlparse(raw_path).path
        body = payload if payload is not None else {}
        verb = method.upper()

        try:
            if verb == "GET" and path == "/healthz":
                ptr = self.engine.switch_service.current_pointer()
                return HTTPStatus.OK, {
                    "status": "ok",
                    "service": "marina-berth-index",
                    "active_generation_id": ptr.active_generation_id,
                    "lock_version": ptr.lock_version,
                }
            if verb == "GET" and path == "/routes":
                return HTTPStatus.OK, {"routes": ROUTE_TABLE}
            if verb == "GET" and path == "/api/v1/marina/state":
                return HTTPStatus.OK, self.engine.get_state_summary()
            if verb == "GET" and path == "/api/v1/marina/journal":
                entries = [e.to_dict() for e in self.engine.journal_service.list_entries()]
                chain_ok, errs = self.engine.journal_service.verify_chain()
                return HTTPStatus.OK, {
                    "chain_valid": chain_ok,
                    "chain_errors": errs,
                    "entries": entries,
                }
            if verb == "POST" and path == "/api/v1/marina/deltas/ingest":
                res = self.engine.delta_service.ingest_raw_dicts(body.get("deltas", []))
                return HTTPStatus.OK, res.to_dict()
            if verb == "POST" and path == "/api/v1/marina/index/publish":
                res = self.engine.publish_delta_batch(
                    raw_deltas=body.get("deltas", []),
                    raw_notices=body.get("notices", []),
                    expected_lock_version=body.get("expected_lock_version"),
                    incremental=bool(body.get("incremental", True)),
                    order_id=body.get("order_id"),
                )
                status = HTTPStatus.OK if res["switch_result"]["committed"] else HTTPStatus.CONFLICT
                return status, res
            if verb == "POST" and path == "/api/v1/marina/tombstones/compile":
                gen_id = int(body.get("generation_id") or self.engine.switch_service.allocate_generation_id())
                snap = self.engine.tombstone_service.compile_and_persist(
                    generation_id=gen_id,
                    raw_notices=body.get("notices", []),
                    base_generation_id=body.get("base_generation_id"),
                )
                return HTTPStatus.OK, snap.to_dict()
            if verb == "POST" and path == "/api/v1/marina/search":
                return HTTPStatus.OK, self.engine.search_berths(body)
            if verb == "POST" and path == "/api/v1/marina/evaluate":
                return HTTPStatus.OK, self.engine.evaluate_queries(
                    raw_queries=body.get("queries", []),
                    k=int(body.get("k", 5)),
                )
            if verb == "POST" and path == "/api/v1/marina/dredge/recall":
                res = self.engine.issue_dredge_recall(
                    raw_recall=body,
                    expected_lock_version=body.get("expected_lock_version"),
                    order_id=body.get("order_id"),
                )
                status = HTTPStatus.OK if res["committed"] else HTTPStatus.CONFLICT
                return status, res
            if verb == "POST" and path == "/api/v1/marina/rollback":
                res = self.engine.rollback(
                    target_generation_id=int(body["target_generation_id"]),
                    reason=str(body.get("reason", "API rollback")),
                    expected_lock_version=body.get("expected_lock_version"),
                    order_id=body.get("order_id"),
                )
                status = HTTPStatus.OK if res["committed"] else HTTPStatus.CONFLICT
                return status, res
            if verb == "POST" and path == "/api/v1/marina/reconcile":
                res = self.engine.reconcile(
                    window_start=int(body.get("window_start", 1764910800)),
                    window_end=int(body.get("window_end", 1764925200)),
                )
                return HTTPStatus.OK, res

            return HTTPStatus.NOT_FOUND, {"error": "ROUTE_NOT_FOUND", "path": path}
        except MarinaIndexError as exc:
            conflict_codes = {
                ReasonCode.STALE_GENERATION_CONFLICT,
                ReasonCode.GENERATION_ID_COLLISION,
                ReasonCode.IDEMPOTENCY_KEY_REUSED,
                ReasonCode.ROLLBACK_TARGET_VOIDED,
            }
            if exc.reason_code in conflict_codes:
                return HTTPStatus.CONFLICT, {
                    "error": exc.reason_code,
                    "message": exc.message,
                }
            return HTTPStatus.BAD_REQUEST, {
                "error": exc.reason_code,
                "message": exc.message,
            }
        except (KeyError, TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST, {
                "error": "INVALID_REQUEST",
                "message": str(exc),
            }


def create_app(
    state_dir: str | Path | None = None,
    policy_path: str | Path | None = None,
) -> MarinaRouter:
    """Factory returning the in-process MarinaRouter for tests or server binding."""
    return MarinaRouter(state_dir=state_dir, policy_path=policy_path)


def create_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    state_dir: str | Path | None = None,
    policy_path: str | Path | None = None,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the MarinaRouter."""
    router = create_app(state_dir=state_dir, policy_path=policy_path)

    class Handler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, data: dict[str, Any]) -> None:
            encoded = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            status_code, data = router.dispatch("GET", self.path)
            self._send_json(status_code, data)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                payload = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "INVALID_JSON", "message": str(exc)},
                )
                return
            status_code, data = router.dispatch("POST", self.path, payload)
            self._send_json(status_code, data)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A003
            return

    return ThreadingHTTPServer((host, port), Handler)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run marina_berth_index HTTP API server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--policy-path", default=None)
    args = parser.parse_args()
    server = create_server(
        host=args.host,
        port=args.port,
        state_dir=args.state_dir,
        policy_path=args.policy_path,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
