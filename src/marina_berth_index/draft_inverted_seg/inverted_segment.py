"""Core inverted segment builder and generation-keyed reader cache."""

from __future__ import annotations

import math
import re
from typing import Iterable

from ..berth_delta_stream.contracts import ResolvedBerthSpec
from ..core.harbor_wal import ReasonCode, compute_digest
from .contracts import BerthPostingDoc, SegmentSnapshot

TOKEN_RE = re.compile(r"[a-z0-9]+")


def tokenize_facility_terms(tags: Iterable[str], pier: str) -> list[str]:
    """Tokenize berth facility tags and pier metadata into normalized terms."""
    tokens: list[str] = []
    for raw in list(tags) + [pier]:
        lowered = raw.lower().strip()
        if not lowered:
            continue
        tokens.append(lowered)
        for piece in TOKEN_RE.findall(lowered):
            if piece != lowered:
                tokens.append(piece)
    return tokens


def quantize_bucket(value: float, step: float, prefix: str) -> str:
    """Map continuous meter measurement into deterministic quantized posting bucket."""
    safe_step = max(0.1, float(step))
    idx = int(math.floor(max(0.0, value) / safe_step))
    lo = round(idx * safe_step, 2)
    hi = round((idx + 1) * safe_step, 2)
    return f"{prefix}:{lo:.2f}-{hi:.2f}"


def build_incremental_snapshot(
    generation_id: int,
    config_hash: str,
    resolved_berths: dict[str, ResolvedBerthSpec],
    deleted_berth_ids: Iterable[str] = (),
    base_snapshot: SegmentSnapshot | None = None,
    draft_bucket_step_m: float = 0.5,
    loa_bucket_step_m: float = 3.0,
) -> SegmentSnapshot:
    """Apply incremental upserts/deletes onto base_snapshot and rebuild inverted postings."""
    docs: dict[str, BerthPostingDoc] = dict(base_snapshot.docs) if base_snapshot else {}
    for del_id in deleted_berth_ids:
        docs.pop(del_id, None)

    for berth_id, spec in sorted(resolved_berths.items()):
        draft_bucket = quantize_bucket(spec.draft_limit_m, draft_bucket_step_m, "draft")
        loa_bucket = quantize_bucket(spec.loa_max_m, loa_bucket_step_m, "loa")
        docs[berth_id] = BerthPostingDoc(
            berth_id=spec.berth_id,
            pier=spec.pier,
            loa_max_m=spec.loa_max_m,
            beam_max_m=spec.beam_max_m,
            draft_limit_m=spec.draft_limit_m,
            shorepower=spec.shorepower,
            facility_tags=spec.facility_tags,
            availability_intervals=tuple(iv.to_dict() for iv in spec.availability_intervals),
            berth_fee_cny_hr=spec.berth_fee_cny_hr,
            draft_bucket=draft_bucket,
            loa_bucket=loa_bucket,
        )

    draft_map: dict[str, list[str]] = {}
    loa_map: dict[str, list[str]] = {}
    sp_map: dict[str, list[str]] = {}
    fac_map: dict[str, dict[str, int]] = {}
    doc_lengths: dict[str, int] = {}

    for berth_id in sorted(docs):
        doc = docs[berth_id]
        draft_map.setdefault(doc.draft_bucket, []).append(berth_id)
        loa_map.setdefault(doc.loa_bucket, []).append(berth_id)
        for sp in doc.shorepower:
            sp_map.setdefault(sp, []).append(berth_id)
        terms = tokenize_facility_terms(doc.facility_tags, doc.pier)
        doc_lengths[berth_id] = len(terms)
        for term in terms:
            postings = fac_map.setdefault(term, {})
            postings[berth_id] = postings.get(berth_id, 0) + 1

    avg_len = (sum(doc_lengths.values()) / len(doc_lengths)) if doc_lengths else 0.0
    digest_material = {
        "generation_id": generation_id,
        "config_hash": config_hash,
        "docs": {k: v.to_dict() for k, v in sorted(docs.items())},
    }
    seg_digest = compute_digest(digest_material)
    return SegmentSnapshot(
        generation_id=generation_id,
        config_hash=config_hash,
        segment_digest=seg_digest,
        docs=docs,
        draft_postings={k: tuple(v) for k, v in sorted(draft_map.items())},
        loa_postings={k: tuple(v) for k, v in sorted(loa_map.items())},
        shorepower_postings={k: tuple(v) for k, v in sorted(sp_map.items())},
        facility_postings={k: dict(sorted(v.items())) for k, v in sorted(fac_map.items())},
        doc_lengths=doc_lengths,
        avg_doc_len=avg_len,
    )


class SegmentReaderCache:
    """Generation- and config-hash-keyed inverted segment cache."""

    def __init__(self, max_entries: int = 256) -> None:
        self._max_entries = max(1, int(max_entries))
        self._active_key: tuple[int, str, str] | None = None
        self._active_snapshot: SegmentSnapshot | None = None
        self._invalidation_count: int = 0
        self._hit_count: int = 0

    @property
    def invalidation_count(self) -> int:
        return self._invalidation_count

    @property
    def hit_count(self) -> int:
        return self._hit_count

    @property
    def active_key(self) -> tuple[int, str, str] | None:
        return self._active_key

    def resolve(self, snapshot: SegmentSnapshot) -> tuple[SegmentSnapshot, str]:
        """Return cached snapshot iff (generation_id, config_hash, segment_digest) matches."""
        candidate_key = (snapshot.generation_id, snapshot.config_hash, snapshot.segment_digest)
        if self._active_key == candidate_key and self._active_snapshot is not None:
            self._hit_count += 1
            return self._active_snapshot, ReasonCode.CACHE_HIT
        if self._active_key is not None:
            self._invalidation_count += 1
        self._active_key = candidate_key
        self._active_snapshot = snapshot
        return snapshot, ReasonCode.CACHE_INVALIDATED_GEN_SWITCH

    def invalidate_all(self) -> None:
        if self._active_key is not None:
            self._invalidation_count += 1
        self._active_key = None
        self._active_snapshot = None
