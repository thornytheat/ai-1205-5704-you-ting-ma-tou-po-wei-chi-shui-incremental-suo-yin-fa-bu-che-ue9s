"""SQLite WAL optimistic-lock generation staging and atomic pointer CAS router."""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any

from ..core.harbor_wal import (
    ActivePointerRecord,
    HarborWalStore,
    MarinaIndexError,
    ReasonCode,
    atomic_write_json,
    compute_digest,
)
from .contracts import AtomicSwitchResult, GenerationRecord


class GenerationRouter:
    """Coordinates staged generation registration and CAS pointer switching."""

    def __init__(self, store: HarborWalStore, view_dir: Path | None = None) -> None:
        self._store = store
        self._view_dir = view_dir or store.db_path.parent

    def allocate_next_generation_id(self) -> int:
        """Reserve the next strictly monotonic generation id under a SQLite write lock.

        Concurrent publish and dredge-closure writers draw from the same
        sequence so they can never share a generation id and clobber each
        other's snapshots.
        """
        return self._store.reserve_generation_id()

    def register_staged_generation(
        self,
        generation_id: int,
        config_hash: str,
        segment_digest: str,
        tombstone_digest: str,
        parent_generation_id: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> GenerationRecord:
        """Persist a staged generation record after verifying snapshot integrity."""
        now = time.time()
        meta = dict(metadata or {})
        meta_json = json.dumps(meta, sort_keys=True, ensure_ascii=False)
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                seg_row = conn.execute(
                    "SELECT digest FROM harbor_segment_snapshots WHERE generation_id = ?;",
                    (generation_id,),
                ).fetchone()
                tomb_row = conn.execute(
                    "SELECT digest FROM harbor_tombstone_snapshots WHERE generation_id = ?;",
                    (generation_id,),
                ).fetchone()
                if seg_row is None or str(seg_row["digest"]) != segment_digest:
                    raise MarinaIndexError(
                        "MISSING_OR_MISMATCHED_SEGMENT",
                        f"Segment snapshot missing or digest mismatch for gen={generation_id}",
                    )
                if tomb_row is None or str(tomb_row["digest"]) != tombstone_digest:
                    raise MarinaIndexError(
                        "MISSING_OR_MISMATCHED_TOMBSTONE",
                        f"Tombstone snapshot missing or digest mismatch for gen={generation_id}",
                    )
                existing_gen = conn.execute(
                    "SELECT generation_id FROM harbor_generations WHERE generation_id = ?;",
                    (generation_id,),
                ).fetchone()
                if existing_gen is not None:
                    raise MarinaIndexError(
                        ReasonCode.GENERATION_ID_COLLISION,
                        (
                            f"Generation id {generation_id} is already staged or active; a publish "
                            "and a dredge closure must never share a generation id"
                        ),
                    )
                conn.execute(
                    """
                    INSERT INTO harbor_generations
                    (generation_id, config_hash, segment_digest, tombstone_digest,
                     status, parent_generation_id, created_at, metadata_json)
                    VALUES (?, ?, ?, ?, 'STAGED', ?, ?, ?);
                    """,
                    (
                        generation_id,
                        config_hash,
                        segment_digest,
                        tombstone_digest,
                        parent_generation_id,
                        now,
                        meta_json,
                    ),
                )
                conn.execute("COMMIT;")
            except sqlite3.IntegrityError as exc:
                conn.execute("ROLLBACK;")
                raise MarinaIndexError(
                    ReasonCode.GENERATION_ID_COLLISION,
                    f"Generation id {generation_id} collided on insert: {exc}",
                ) from exc
            except Exception:
                conn.execute("ROLLBACK;")
                raise

        return GenerationRecord(
            generation_id=generation_id,
            config_hash=config_hash,
            segment_digest=segment_digest,
            tombstone_digest=tombstone_digest,
            status="STAGED",
            parent_generation_id=parent_generation_id,
            created_at=now,
            metadata=meta,
        )

    def compare_and_swap_active(
        self,
        target_generation_id: int,
        expected_lock_version: int,
        target_status: str = "ACTIVE",
        previous_status: str = "SUPERSEDED",
    ) -> AtomicSwitchResult:
        """Atomically switch active generation using optimistic lock CAS."""
        now = time.time()
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                gen_row = conn.execute(
                    """
                    SELECT generation_id, config_hash, segment_digest, tombstone_digest, status
                    FROM harbor_generations WHERE generation_id = ?;
                    """,
                    (target_generation_id,),
                ).fetchone()
                if gen_row is None:
                    raise MarinaIndexError(
                        ReasonCode.ROLLBACK_TARGET_NOT_FOUND,
                        f"Target generation {target_generation_id} is not registered",
                    )
                if str(gen_row["status"]) == "ROLLED_BACK":
                    raise MarinaIndexError(
                        ReasonCode.ROLLBACK_TARGET_VOIDED,
                        (
                            f"Generation {target_generation_id} was rolled back and voided; it can "
                            "never be selected as a rollback target again"
                        ),
                    )

                ptr_row = conn.execute(
                    """
                    SELECT active_generation_id, config_hash, lock_version
                    FROM harbor_active_pointer WHERE lock_key = 'active';
                    """
                ).fetchone()
                assert ptr_row is not None
                prev_gen_id = int(ptr_row["active_generation_id"])
                actual_version = int(ptr_row["lock_version"])
                target_config_hash = str(gen_row["config_hash"])

                if actual_version != expected_lock_version:
                    conn.execute("ROLLBACK;")
                    view_digest = compute_digest(
                        {
                            "active_generation_id": prev_gen_id,
                            "lock_version": actual_version,
                            "rejected_target": target_generation_id,
                        }
                    )
                    return AtomicSwitchResult(
                        committed=False,
                        reason_code=ReasonCode.STALE_GENERATION_CONFLICT,
                        previous_generation_id=prev_gen_id,
                        active_generation_id=prev_gen_id,
                        config_hash=str(ptr_row["config_hash"]),
                        expected_lock_version=expected_lock_version,
                        new_lock_version=actual_version,
                        view_digest=view_digest,
                    )

                cursor = conn.execute(
                    """
                    UPDATE harbor_active_pointer
                    SET active_generation_id = ?, config_hash = ?,
                        lock_version = lock_version + 1, updated_at = ?
                    WHERE lock_key = 'active' AND lock_version = ?;
                    """,
                    (target_generation_id, target_config_hash, now, expected_lock_version),
                )
                if cursor.rowcount != 1:
                    conn.execute("ROLLBACK;")
                    return AtomicSwitchResult(
                        committed=False,
                        reason_code=ReasonCode.STALE_GENERATION_CONFLICT,
                        previous_generation_id=prev_gen_id,
                        active_generation_id=prev_gen_id,
                        config_hash=str(ptr_row["config_hash"]),
                        expected_lock_version=expected_lock_version,
                        new_lock_version=actual_version,
                        view_digest=compute_digest({"conflict": True}),
                    )

                if prev_gen_id > 0 and prev_gen_id != target_generation_id:
                    conn.execute(
                        "UPDATE harbor_generations SET status = ? WHERE generation_id = ?;",
                        (previous_status, prev_gen_id),
                    )
                conn.execute(
                    "UPDATE harbor_generations SET status = ? WHERE generation_id = ?;",
                    (target_status, target_generation_id),
                )
                conn.execute("COMMIT;")
            except Exception:
                try:
                    conn.execute("ROLLBACK;")
                except Exception:
                    pass
                raise

        new_version = expected_lock_version + 1
        view_payload = {
            "active_generation_id": target_generation_id,
            "previous_generation_id": prev_gen_id,
            "config_hash": target_config_hash,
            "lock_version": new_version,
            "segment_digest": str(gen_row["segment_digest"]),
            "tombstone_digest": str(gen_row["tombstone_digest"]),
            "updated_at": now,
        }
        view_digest = compute_digest(view_payload)
        view_payload["view_digest"] = view_digest
        atomic_write_json(self._view_dir / "active_generation_view.json", view_payload)

        return AtomicSwitchResult(
            committed=True,
            reason_code=ReasonCode.OK,
            previous_generation_id=prev_gen_id,
            active_generation_id=target_generation_id,
            config_hash=target_config_hash,
            expected_lock_version=expected_lock_version,
            new_lock_version=new_version,
            view_digest=view_digest,
        )

    def update_generation_status(self, generation_id: int, status: str) -> None:
        """Persist a terminal generation status such as ROLLED_BACK after a local unseal."""
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cursor = conn.execute(
                    "UPDATE harbor_generations SET status = ? WHERE generation_id = ?;",
                    (status, generation_id),
                )
                if cursor.rowcount != 1:
                    raise MarinaIndexError(
                        ReasonCode.ROLLBACK_TARGET_NOT_FOUND,
                        f"Cannot update status of missing generation {generation_id}",
                    )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def get_generation(self, generation_id: int) -> GenerationRecord | None:
        with self._store.connect() as conn:
            row = conn.execute(
                """
                SELECT generation_id, config_hash, segment_digest, tombstone_digest,
                       status, parent_generation_id, created_at, metadata_json
                FROM harbor_generations WHERE generation_id = ?;
                """,
                (generation_id,),
            ).fetchone()
        if row is None:
            return None
        return GenerationRecord(
            generation_id=int(row["generation_id"]),
            config_hash=str(row["config_hash"]),
            segment_digest=str(row["segment_digest"]),
            tombstone_digest=str(row["tombstone_digest"]),
            status=str(row["status"]),
            parent_generation_id=(
                int(row["parent_generation_id"])
                if row["parent_generation_id"] is not None
                else None
            ),
            created_at=float(row["created_at"]),
            metadata=json.loads(str(row["metadata_json"])),
        )

    def list_generations(self) -> list[GenerationRecord]:
        with self._store.connect() as conn:
            rows = conn.execute(
                """
                SELECT generation_id, config_hash, segment_digest, tombstone_digest,
                       status, parent_generation_id, created_at, metadata_json
                FROM harbor_generations
                ORDER BY generation_id ASC;
                """
            ).fetchall()
        return [
            GenerationRecord(
                generation_id=int(row["generation_id"]),
                config_hash=str(row["config_hash"]),
                segment_digest=str(row["segment_digest"]),
                tombstone_digest=str(row["tombstone_digest"]),
                status=str(row["status"]),
                parent_generation_id=(
                    int(row["parent_generation_id"])
                    if row["parent_generation_id"] is not None
                    else None
                ),
                created_at=float(row["created_at"]),
                metadata=json.loads(str(row["metadata_json"])),
            )
            for row in rows
        ]

    def current_pointer(self) -> ActivePointerRecord:
        return self._store.read_active_pointer()
