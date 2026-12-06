"""Data contracts for incremental draft/shore-power/facility inverted segments."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class BerthPostingDoc:
    """Indexed berth posting document stored inside a generation snapshot."""

    berth_id: str
    pier: str
    loa_max_m: float
    beam_max_m: float
    draft_limit_m: float
    shorepower: tuple[str, ...]
    facility_tags: tuple[str, ...]
    availability_intervals: tuple[dict[str, int], ...]
    berth_fee_cny_hr: float
    draft_bucket: str
    loa_bucket: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "berth_id": self.berth_id,
            "pier": self.pier,
            "loa_max_m": self.loa_max_m,
            "beam_max_m": self.beam_max_m,
            "draft_limit_m": self.draft_limit_m,
            "shorepower": list(self.shorepower),
            "facility_tags": list(self.facility_tags),
            "availability_intervals": [dict(iv) for iv in self.availability_intervals],
            "berth_fee_cny_hr": self.berth_fee_cny_hr,
            "draft_bucket": self.draft_bucket,
            "loa_bucket": self.loa_bucket,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> BerthPostingDoc:
        return cls(
            berth_id=str(raw["berth_id"]),
            pier=str(raw["pier"]),
            loa_max_m=float(raw["loa_max_m"]),
            beam_max_m=float(raw["beam_max_m"]),
            draft_limit_m=float(raw["draft_limit_m"]),
            shorepower=tuple(str(x) for x in raw.get("shorepower", [])),
            facility_tags=tuple(str(x) for x in raw.get("facility_tags", [])),
            availability_intervals=tuple(dict(iv) for iv in raw.get("availability_intervals", [])),
            berth_fee_cny_hr=float(raw.get("berth_fee_cny_hr", 0.0)),
            draft_bucket=str(raw["draft_bucket"]),
            loa_bucket=str(raw["loa_bucket"]),
        )


@dataclass(frozen=True)
class SegmentSnapshot:
    """Immutable inverted segment snapshot bound to (generation_id, config_hash)."""

    generation_id: int
    config_hash: str
    segment_digest: str
    docs: dict[str, BerthPostingDoc]
    draft_postings: dict[str, tuple[str, ...]]
    loa_postings: dict[str, tuple[str, ...]]
    shorepower_postings: dict[str, tuple[str, ...]]
    facility_postings: dict[str, dict[str, int]]
    doc_lengths: dict[str, int]
    avg_doc_len: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "config_hash": self.config_hash,
            "segment_digest": self.segment_digest,
            "docs": {k: v.to_dict() for k, v in sorted(self.docs.items())},
            "draft_postings": {k: list(v) for k, v in sorted(self.draft_postings.items())},
            "loa_postings": {k: list(v) for k, v in sorted(self.loa_postings.items())},
            "shorepower_postings": {k: list(v) for k, v in sorted(self.shorepower_postings.items())},
            "facility_postings": {
                term: {bid: int(tf) for bid, tf in sorted(postings.items())}
                for term, postings in sorted(self.facility_postings.items())
            },
            "doc_lengths": {k: int(v) for k, v in sorted(self.doc_lengths.items())},
            "avg_doc_len": self.avg_doc_len,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SegmentSnapshot:
        return cls(
            generation_id=int(raw["generation_id"]),
            config_hash=str(raw["config_hash"]),
            segment_digest=str(raw["segment_digest"]),
            docs={k: BerthPostingDoc.from_dict(v) for k, v in raw.get("docs", {}).items()},
            draft_postings={k: tuple(v) for k, v in raw.get("draft_postings", {}).items()},
            loa_postings={k: tuple(v) for k, v in raw.get("loa_postings", {}).items()},
            shorepower_postings={k: tuple(v) for k, v in raw.get("shorepower_postings", {}).items()},
            facility_postings={
                term: {bid: int(tf) for bid, tf in postings.items()}
                for term, postings in raw.get("facility_postings", {}).items()
            },
            doc_lengths={k: int(v) for k, v in raw.get("doc_lengths", {}).items()},
            avg_doc_len=float(raw.get("avg_doc_len", 0.0)),
        )


@dataclass(frozen=True)
class SegmentBuildReport:
    """Summary metrics produced after applying an incremental segment update."""

    generation_id: int
    config_hash: str
    segment_digest: str
    total_berths: int
    upserted_berths: int
    deleted_berths: int
    draft_bucket_count: int
    facility_term_count: int
    cache_status: str
    cache_invalidation_count: int = 0
    reason_code: str = "OK"
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "config_hash": self.config_hash,
            "segment_digest": self.segment_digest,
            "total_berths": self.total_berths,
            "upserted_berths": self.upserted_berths,
            "deleted_berths": self.deleted_berths,
            "draft_bucket_count": self.draft_bucket_count,
            "facility_term_count": self.facility_term_count,
            "cache_status": self.cache_status,
            "cache_invalidation_count": self.cache_invalidation_count,
            "reason_code": self.reason_code,
            "metadata": dict(self.metadata),
        }
