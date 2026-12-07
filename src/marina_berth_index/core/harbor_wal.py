"""SQLite WAL state store, atomic JSON persistence, and policy digest utilities."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator


class ReasonCode:
    """Explicit deterministic status and error reason codes."""

    OK = "OK"
    PRIORITY_CONFLICT_RESOLVED = "PRIORITY_CONFLICT_RESOLVED"
    ADJACENT_INTERVAL_MERGED = "ADJACENT_INTERVAL_MERGED"
    INVALID_INTERVAL = "INVALID_INTERVAL"
    OVERLAP_CONFLICT = "OVERLAP_CONFLICT"
    STALE_GENERATION_CONFLICT = "STALE_GENERATION_CONFLICT"
    CACHE_INVALIDATED_GEN_SWITCH = "CACHE_INVALIDATED_GEN_SWITCH"
    CACHE_HIT = "CACHE_HIT"
    EMPTY_RELEVANT_SET = "EMPTY_RELEVANT_SET"
    ALL_BERTHS_TOMBSTONED = "ALL_BERTHS_TOMBSTONED"
    ROLLBACK_COMMITTED = "ROLLBACK_COMMITTED"
    ROLLBACK_TARGET_NOT_FOUND = "ROLLBACK_TARGET_NOT_FOUND"
    ROLLBACK_TARGET_VOIDED = "ROLLBACK_TARGET_VOIDED"
    GENERATION_ID_COLLISION = "GENERATION_ID_COLLISION"
    IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
    IDEMPOTENCY_KEY_REUSED = "IDEMPOTENCY_KEY_REUSED"
    RECONCILE_VERIFIED = "RECONCILE_VERIFIED"
    RECONCILE_MISMATCH = "RECONCILE_MISMATCH"


class MarinaIndexError(RuntimeError):
    """Domain error carrying a deterministic reason code."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code
        self.message = message


def compute_digest(payload: Any) -> str:
    """Return a deterministic 16-char SHA-256 hex digest for JSON-serializable objects."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _default_policy_path() -> Path:
    env_path = os.environ.get("MARINA_POLICY_PATH")
    if env_path:
        return Path(env_path)
    package_root = Path(__file__).resolve().parents[3]
    candidate = package_root / "configs" / "harbor_policy.json"
    if candidate.is_file():
        return candidate
    return Path("configs/harbor_policy.json")


def load_harbor_policy(policy_path: str | Path | None = None) -> tuple[dict[str, Any], str]:
    """Load harbor policy JSON and return (policy_dict, config_hash)."""
    path = Path(policy_path) if policy_path is not None else _default_policy_path()
    if path.is_file():
        data = json.loads(path.read_text(encoding="utf-8"))
    else:
        data = {
            "policy_version": "2026.12.05",
            "keel_clearance_margin_m": 0.35,
            "beam_clearance_margin_m": 0.25,
            "loa_clearance_margin_m": 0.5,
            "draft_bucket_step_m": 0.5,
            "loa_bucket_step_m": 3.0,
            "shorepower_tiers": ["30A", "50A", "3-phase"],
            "source_priority": {
                "harbor_master": 100,
                "dredge_dispatch": 90,
                "dock_sensor": 70,
                "operator_manual": 50,
                "telemetry_sync": 30,
            },
            "bm25": {"k1": 1.35, "b": 0.72},
            "fusion": {
                "method": "rrf_zscore",
                "rrf_k": 60,
                "weights": {
                    "draft_fit": 0.4,
                    "shorepower_match": 0.35,
                    "bm25_facility": 0.25,
                },
                "calibration_temperature": 1.0,
            },
            "cache": {"max_entries": 256},
        }
    return data, compute_digest(data)


def _is_dir_writable(path: Path) -> bool:
    try:
        path.mkdir(parents=True, exist_ok=True)
        probe = path / ".write_probe"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink(missing_ok=True)
        return True
    except OSError:
        return False


def resolve_state_dir(explicit_dir: str | Path | None = None) -> Path:
    """Resolve a writable runtime state directory safe for read-only containers."""
    if explicit_dir is not None:
        target = Path(explicit_dir)
        target.mkdir(parents=True, exist_ok=True)
        return target
    env_dir = os.environ.get("MARINA_STATE_DIR")
    if env_dir:
        target = Path(env_dir)
        target.mkdir(parents=True, exist_ok=True)
        return target
    cwd_var = Path.cwd() / "var" / "marina_state"
    if os.access(Path.cwd(), os.W_OK) and _is_dir_writable(cwd_var):
        return cwd_var
    tmp_dir = Path(tempfile.gettempdir()) / "marina_berth_index"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    return tmp_dir


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    """Atomically write JSON payload to disk using temp file + fsync + os.replace."""
    target = Path(target_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False)
    fd, tmp_name = tempfile.mkstemp(prefix=".tmp_", suffix=".json", dir=str(target.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
    finally:
        if os.path.exists(tmp_name):
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
    return target


@dataclass(frozen=True)
class ActivePointerRecord:
    """Current active index generation pointer stored in SQLite WAL."""

    lock_key: str
    active_generation_id: int
    config_hash: str
    lock_version: int
    updated_at: float


class HarborWalStore:
    """SQLite WAL backing store for generation pointers, snapshots, and journal receipts."""

    def __init__(self, db_path: str | Path | None = None) -> None:
        if db_path is None:
            state_dir = resolve_state_dir()
            self.db_path = state_dir / "harbor_index.db"
        else:
            self.db_path = Path(db_path)
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            yield conn
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harbor_generations (
                        generation_id INTEGER PRIMARY KEY,
                        config_hash TEXT NOT NULL,
                        segment_digest TEXT NOT NULL,
                        tombstone_digest TEXT NOT NULL,
                        status TEXT NOT NULL,
                        parent_generation_id INTEGER,
                        created_at REAL NOT NULL,
                        metadata_json TEXT NOT NULL
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harbor_active_pointer (
                        lock_key TEXT PRIMARY KEY,
                        active_generation_id INTEGER NOT NULL,
                        config_hash TEXT NOT NULL,
                        lock_version INTEGER NOT NULL,
                        updated_at REAL NOT NULL
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harbor_segment_snapshots (
                        generation_id INTEGER PRIMARY KEY,
                        config_hash TEXT NOT NULL,
                        snapshot_json TEXT NOT NULL,
                        digest TEXT NOT NULL
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harbor_tombstone_snapshots (
                        generation_id INTEGER PRIMARY KEY,
                        snapshot_json TEXT NOT NULL,
                        digest TEXT NOT NULL
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harbor_journal_entries (
                        seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        receipt_id TEXT UNIQUE NOT NULL,
                        generation_id INTEGER NOT NULL,
                        event_kind TEXT NOT NULL,
                        reason_code TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        digest TEXT NOT NULL,
                        created_at REAL NOT NULL
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harbor_generation_sequence (
                        seq_key TEXT PRIMARY KEY,
                        last_generation_id INTEGER NOT NULL
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harbor_idempotent_orders (
                        order_id TEXT PRIMARY KEY,
                        order_kind TEXT NOT NULL,
                        request_digest TEXT NOT NULL,
                        response_json TEXT NOT NULL,
                        response_status INTEGER NOT NULL,
                        idempotent_replay INTEGER NOT NULL DEFAULT 0,
                        created_at REAL NOT NULL
                    );
                    """
                )
                existing = conn.execute(
                    "SELECT lock_key FROM harbor_active_pointer WHERE lock_key = 'active';"
                ).fetchone()
                if existing is None:
                    now = time.time()
                    conn.execute(
                        """
                        INSERT INTO harbor_active_pointer
                        (lock_key, active_generation_id, config_hash, lock_version, updated_at)
                        VALUES ('active', 0, 'bootstrap', 0, ?);
                        """,
                        (now,),
                    )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def read_active_pointer(self) -> ActivePointerRecord:
        with self.connect() as conn:
            row = conn.execute(
                """
                SELECT lock_key, active_generation_id, config_hash, lock_version, updated_at
                FROM harbor_active_pointer
                WHERE lock_key = 'active';
                """
            ).fetchone()
            assert row is not None
            return ActivePointerRecord(
                lock_key=str(row["lock_key"]),
                active_generation_id=int(row["active_generation_id"]),
                config_hash=str(row["config_hash"]),
                lock_version=int(row["lock_version"]),
                updated_at=float(row["updated_at"]),
            )

    def reserve_generation_id(self) -> int:
        """Atomically reserve a strictly monotonic generation id under a WAL write lock.

        Concurrent publishers and dredge closure issuers draw from this single
        sequence, so two writers can never stage the same generation id and
        clobber each other's snapshot.
        """
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                row = conn.execute(
                    "SELECT last_generation_id FROM harbor_generation_sequence WHERE seq_key = 'gen';"
                ).fetchone()
                if row is None:
                    # Keep continuity with any generations created before the sequence existed.
                    max_row = conn.execute(
                        "SELECT COALESCE(MAX(generation_id), 0) AS max_id FROM harbor_generations;"
                    ).fetchone()
                    next_id = int(max_row["max_id"]) + 1
                    conn.execute(
                        "INSERT INTO harbor_generation_sequence (seq_key, last_generation_id) VALUES ('gen', ?);",
                        (next_id,),
                    )
                else:
                    next_id = int(row["last_generation_id"]) + 1
                    conn.execute(
                        "UPDATE harbor_generation_sequence SET last_generation_id = ? WHERE seq_key = 'gen';",
                        (next_id,),
                    )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return next_id

    def get_idempotent_order(self, order_id: str) -> "IdempotentOrderRecord | None":
        """Return a previously completed idempotent order, or None on first attempt."""
        with self.connect() as conn:
            row = conn.execute(
                """
                SELECT order_id, order_kind, request_digest, response_json, response_status,
                       idempotent_replay, created_at
                FROM harbor_idempotent_orders WHERE order_id = ?;
                """,
                (order_id,),
            ).fetchone()
        if row is None:
            return None
        return IdempotentOrderRecord(
            order_id=str(row["order_id"]),
            order_kind=str(row["order_kind"]),
            request_digest=str(row["request_digest"]),
            response=json.loads(str(row["response_json"])),
            response_status=int(row["response_status"]),
            idempotent_replay=bool(row["idempotent_replay"]),
            created_at=float(row["created_at"]),
        )

    def save_idempotent_order(
        self,
        order_id: str,
        order_kind: str,
        request_digest: str,
        response: dict[str, Any],
        response_status: int,
    ) -> bool:
        """Persist a completed idempotent order. Returns False if the order already exists."""
        now = time.time()
        encoded = json.dumps(response, sort_keys=True, ensure_ascii=False)
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cursor = conn.execute(
                    """
                    INSERT OR IGNORE INTO harbor_idempotent_orders
                    (order_id, order_kind, request_digest, response_json, response_status,
                     idempotent_replay, created_at)
                    VALUES (?, ?, ?, ?, ?, 0, ?);
                    """,
                    (order_id, order_kind, request_digest, encoded, int(response_status), now),
                )
                inserted = cursor.rowcount == 1
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return inserted


@dataclass(frozen=True)
class IdempotentOrderRecord:
    """Stored first-execution result of an idempotent publish/recall/rollback order."""

    order_id: str
    order_kind: str
    request_digest: str
    response: dict[str, Any]
    response_status: int
    idempotent_replay: bool
    created_at: float
