"""Public facade service for M3 dredge closure tombstones and shore-power outage masks."""

from __future__ import annotations

import json
import sqlite3
from typing import Any, Iterable

from ..core.harbor_wal import HarborWalStore, MarinaIndexError, ReasonCode
from .contracts import DredgeClosureNotice, TombstoneEvaluation, TombstoneSnapshot
from .tombstone_bitmap import compile_tombstone_snapshot, evaluate_berth_window


class ShorepowerTombstoneService:
    """Compile, persist, and query generation-scoped dredge & shore-power tombstones."""

    def __init__(self, store: HarborWalStore) -> None:
        self._store = store

    def compile_and_persist(
        self,
        generation_id: int,
        raw_notices: Iterable[dict[str, Any] | DredgeClosureNotice],
        base_generation_id: int | None = None,
    ) -> TombstoneSnapshot:
        """Compile notices (preserving base_generation_id closures if set) and store in WAL."""
        base_snap = self.load_snapshot(base_generation_id) if base_generation_id else None
        parsed: list[DredgeClosureNotice] = []
        extra_rejected: list[dict[str, str]] = []

        for idx, item in enumerate(raw_notices):
            if isinstance(item, DredgeClosureNotice):
                parsed.append(item)
            else:
                try:
                    parsed.append(DredgeClosureNotice.from_dict(item))
                except (KeyError, TypeError, ValueError) as exc:
                    extra_rejected.append(
                        {
                            "notice_id": str(item.get("notice_id", f"N-{idx}")),
                            "berth_id": str(item.get("berth_id", "")),
                            "reason_code": f"MALFORMED_NOTICE:{type(exc).__name__}",
                        }
                    )

        snapshot = compile_tombstone_snapshot(
            generation_id=generation_id,
            notices=parsed,
            base_snapshot=base_snap,
        )
        if extra_rejected:
            snapshot = TombstoneSnapshot(
                generation_id=snapshot.generation_id,
                tombstone_digest=snapshot.tombstone_digest,
                notices_by_berth=snapshot.notices_by_berth,
                overlap_conflicts=snapshot.overlap_conflicts,
                rejected_notices=snapshot.rejected_notices + tuple(extra_rejected),
            )

        encoded = json.dumps(snapshot.to_dict(), sort_keys=True, ensure_ascii=False)
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT INTO harbor_tombstone_snapshots
                    (generation_id, snapshot_json, digest)
                    VALUES (?, ?, ?);
                    """,
                    (generation_id, encoded, snapshot.tombstone_digest),
                )
                conn.execute("COMMIT;")
            except sqlite3.IntegrityError as exc:
                conn.execute("ROLLBACK;")
                raise MarinaIndexError(
                    ReasonCode.GENERATION_ID_COLLISION,
                    f"Tombstone snapshot for generation {generation_id} already exists: {exc}",
                ) from exc
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return snapshot

    def build_unsealed_snapshot(
        self,
        generation_id: int,
        base_snapshot: TombstoneSnapshot,
        lifted_notice_ids: Iterable[str],
    ) -> TombstoneSnapshot:
        """Compile a new snapshot that only lifts the recalled closures, preserving concurrent notices."""
        lifted = {nid for nid in lifted_notice_ids}
        kept_notices: list[DredgeClosureNotice] = []
        for notices in base_snapshot.notices_by_berth.values():
            for notice in notices:
                if notice.notice_id not in lifted:
                    kept_notices.append(notice)
        return compile_tombstone_snapshot(
            generation_id=generation_id,
            notices=kept_notices,
            base_snapshot=None,
        )

    def load_snapshot(self, generation_id: int) -> TombstoneSnapshot | None:
        """Load generation-scoped tombstone snapshot from SQLite WAL."""
        with self._store.connect() as conn:
            row = conn.execute(
                """
                SELECT snapshot_json FROM harbor_tombstone_snapshots WHERE generation_id = ?;
                """,
                (generation_id,),
            ).fetchone()
        if row is None:
            return None
        return TombstoneSnapshot.from_dict(json.loads(str(row["snapshot_json"])))

    def persist_snapshot(self, snapshot: TombstoneSnapshot) -> TombstoneSnapshot:
        """Persist an already-compiled snapshot (e.g. a locally unsealed generation) to WAL."""
        encoded = json.dumps(snapshot.to_dict(), sort_keys=True, ensure_ascii=False)
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT INTO harbor_tombstone_snapshots
                    (generation_id, snapshot_json, digest)
                    VALUES (?, ?, ?);
                    """,
                    (snapshot.generation_id, encoded, snapshot.tombstone_digest),
                )
                conn.execute("COMMIT;")
            except sqlite3.IntegrityError as exc:
                conn.execute("ROLLBACK;")
                raise MarinaIndexError(
                    ReasonCode.GENERATION_ID_COLLISION,
                    f"Tombstone snapshot for generation {snapshot.generation_id} already exists: {exc}",
                ) from exc
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return snapshot

    def evaluate_berth(
        self,
        snapshot: TombstoneSnapshot | None,
        berth_id: str,
        window_start: int,
        window_end: int,
    ) -> TombstoneEvaluation:
        """Evaluate whether berth is tombstoned or has shore-power offline for [start, end)."""
        return evaluate_berth_window(snapshot, berth_id, window_start, window_end)

    def filter_open_berths(
        self,
        snapshot: TombstoneSnapshot | None,
        berth_ids: Iterable[str],
        window_start: int,
        window_end: int,
        required_shorepower: str | None = None,
    ) -> tuple[list[str], dict[str, TombstoneEvaluation]]:
        """Partition candidate berths into open berths and per-berth tombstone diagnostics."""
        open_ids: list[str] = []
        evaluations: dict[str, TombstoneEvaluation] = {}
        for berth_id in berth_ids:
            ev = evaluate_berth_window(snapshot, berth_id, window_start, window_end)
            evaluations[berth_id] = ev
            if ev.is_tombstoned:
                continue
            if required_shorepower and required_shorepower in ev.offline_shorepower:
                continue
            open_ids.append(berth_id)
        return open_ids, evaluations
