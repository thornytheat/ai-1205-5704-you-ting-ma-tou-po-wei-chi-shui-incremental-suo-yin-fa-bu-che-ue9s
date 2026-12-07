"""Public facade service for M2 incremental draft inverted segments."""

from __future__ import annotations

import json
import sqlite3
from typing import Any, Iterable

from ..berth_delta_stream.contracts import ResolvedBerthSpec
from ..core.harbor_wal import HarborWalStore, MarinaIndexError, ReasonCode
from .contracts import SegmentBuildReport, SegmentSnapshot
from .inverted_segment import SegmentReaderCache, build_incremental_snapshot


class DraftInvertedSegService:
    """Build, persist, and serve generation-keyed draft/shore-power inverted segments."""

    def __init__(self, store: HarborWalStore, max_cache_entries: int = 256) -> None:
        self._store = store
        self._cache = SegmentReaderCache(max_entries=max_cache_entries)

    @property
    def cache_invalidation_count(self) -> int:
        return self._cache.invalidation_count

    @property
    def cache_hit_count(self) -> int:
        return self._cache.hit_count

    def build_and_persist_generation(
        self,
        generation_id: int,
        config_hash: str,
        resolved_berths: dict[str, ResolvedBerthSpec],
        deleted_berth_ids: Iterable[str] = (),
        base_generation_id: int | None = None,
        draft_bucket_step_m: float = 0.5,
        loa_bucket_step_m: float = 3.0,
    ) -> tuple[SegmentSnapshot, SegmentBuildReport]:
        """Build segment snapshot incrementally from base_generation_id and store in SQLite WAL."""
        base_snap = self.load_generation_snapshot(base_generation_id) if base_generation_id else None
        deleted_list = tuple(deleted_berth_ids)
        snapshot = build_incremental_snapshot(
            generation_id=generation_id,
            config_hash=config_hash,
            resolved_berths=resolved_berths,
            deleted_berth_ids=deleted_list,
            base_snapshot=base_snap,
            draft_bucket_step_m=draft_bucket_step_m,
            loa_bucket_step_m=loa_bucket_step_m,
        )
        encoded = json.dumps(snapshot.to_dict(), sort_keys=True, ensure_ascii=False)
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT INTO harbor_segment_snapshots
                    (generation_id, config_hash, snapshot_json, digest)
                    VALUES (?, ?, ?, ?);
                    """,
                    (generation_id, config_hash, encoded, snapshot.segment_digest),
                )
                conn.execute("COMMIT;")
            except sqlite3.IntegrityError as exc:
                conn.execute("ROLLBACK;")
                raise MarinaIndexError(
                    ReasonCode.GENERATION_ID_COLLISION,
                    f"Segment snapshot for generation {generation_id} already exists: {exc}",
                ) from exc
            except Exception:
                conn.execute("ROLLBACK;")
                raise

        _, cache_status = self._cache.resolve(snapshot)
        report = SegmentBuildReport(
            generation_id=generation_id,
            config_hash=config_hash,
            segment_digest=snapshot.segment_digest,
            total_berths=len(snapshot.docs),
            upserted_berths=len(resolved_berths),
            deleted_berths=len(deleted_list),
            draft_bucket_count=len(snapshot.draft_postings),
            facility_term_count=len(snapshot.facility_postings),
            cache_status=cache_status,
            cache_invalidation_count=self._cache.invalidation_count,
        )
        return snapshot, report

    def load_generation_snapshot(
        self,
        generation_id: int,
        expected_config_hash: str | None = None,
    ) -> SegmentSnapshot | None:
        """Load generation snapshot and validate against generation-keyed reader cache."""
        with self._store.connect() as conn:
            row = conn.execute(
                """
                SELECT generation_id, config_hash, snapshot_json, digest
                FROM harbor_segment_snapshots
                WHERE generation_id = ?;
                """,
                (generation_id,),
            ).fetchone()
        if row is None:
            return None
        snapshot = SegmentSnapshot.from_dict(json.loads(str(row["snapshot_json"])))
        if expected_config_hash and snapshot.config_hash != expected_config_hash:
            self._cache.invalidate_all()
            return None
        resolved_snap, _ = self._cache.resolve(snapshot)
        return resolved_snap

    def filter_berth_candidates(
        self,
        snapshot: SegmentSnapshot,
        min_draft_m: float,
        min_loa_m: float,
        min_beam_m: float,
        required_shorepower: str | None = None,
    ) -> list[str]:
        """Return berth_ids from cached snapshot satisfying physical and shore-power filters."""
        cached_snap, _ = self._cache.resolve(snapshot)
        if required_shorepower:
            base_ids = cached_snap.shorepower_postings.get(required_shorepower, ())
        else:
            base_ids = tuple(sorted(cached_snap.docs.keys()))

        matched: list[str] = []
        for berth_id in base_ids:
            doc = cached_snap.docs.get(berth_id)
            if doc is None:
                continue
            if doc.draft_limit_m + 1e-9 < min_draft_m:
                continue
            if doc.loa_max_m + 1e-9 < min_loa_m:
                continue
            if doc.beam_max_m + 1e-9 < min_beam_m:
                continue
            matched.append(berth_id)
        return matched

    def get_cache_telemetry(self) -> dict[str, Any]:
        """Expose reader cache state for cross-module diagnostics."""
        return {
            "active_key": list(self._cache.active_key) if self._cache.active_key else None,
            "hit_count": self._cache.hit_count,
            "invalidation_count": self._cache.invalidation_count,
        }
