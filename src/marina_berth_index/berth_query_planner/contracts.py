"""Data contracts for berth search queries, ranked hits, and retrieval evaluation."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class BerthSearchQuery:
    """Incoming vessel berth search request."""

    query_id: str
    vessel_name: str
    vessel_loa_m: float
    vessel_beam_m: float
    vessel_draft_m: float
    required_shorepower: str
    window_start: int
    window_end: int
    facility_query: str
    top_k: int = 10

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> BerthSearchQuery:
        return cls(
            query_id=str(raw.get("query_id", "Q-LIVE")).strip(),
            vessel_name=str(raw.get("vessel_name", "Unnamed Vessel")).strip(),
            vessel_loa_m=float(raw["vessel_loa_m"]),
            vessel_beam_m=float(raw["vessel_beam_m"]),
            vessel_draft_m=float(raw["vessel_draft_m"]),
            required_shorepower=str(raw.get("required_shorepower", "30A")).strip(),
            window_start=int(raw["window_start"]),
            window_end=int(raw["window_end"]),
            facility_query=str(raw.get("facility_query", "")).strip(),
            top_k=max(1, int(raw.get("top_k", 10))),
        )


@dataclass(frozen=True)
class BerthCandidateScore:
    """Ranked berth hit with per-signal breakdown and calibrated probability."""

    berth_id: str
    pier: str
    draft_limit_m: float
    loa_max_m: float
    beam_max_m: float
    shorepower: tuple[str, ...]
    draft_fit_raw: float
    shorepower_match_raw: float
    bm25_facility_raw: float
    rrf_score: float
    zscore_fused: float
    calibrated_prob: float
    rank: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "berth_id": self.berth_id,
            "pier": self.pier,
            "draft_limit_m": self.draft_limit_m,
            "loa_max_m": self.loa_max_m,
            "beam_max_m": self.beam_max_m,
            "shorepower": list(self.shorepower),
            "draft_fit_raw": round(self.draft_fit_raw, 6),
            "shorepower_match_raw": round(self.shorepower_match_raw, 6),
            "bm25_facility_raw": round(self.bm25_facility_raw, 6),
            "rrf_score": round(self.rrf_score, 6),
            "zscore_fused": round(self.zscore_fused, 6),
            "calibrated_prob": round(self.calibrated_prob, 6),
            "rank": self.rank,
        }


@dataclass(frozen=True)
class BerthSearchResponse:
    """Full response returned by the berth query planner."""

    query_id: str
    generation_id: int
    config_hash: str
    cache_status: str
    status_code: str
    hits: tuple[BerthCandidateScore, ...]
    tombstoned_berths: tuple[str, ...] = field(default_factory=tuple)
    total_candidates_checked: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "generation_id": self.generation_id,
            "config_hash": self.config_hash,
            "cache_status": self.cache_status,
            "status_code": self.status_code,
            "total_candidates_checked": self.total_candidates_checked,
            "tombstoned_berths": list(self.tombstoned_berths),
            "hits": [h.to_dict() for h in self.hits],
        }


@dataclass(frozen=True)
class EvalQueryResult:
    """Offline evaluation breakdown for one vessel query."""

    query_id: str
    status_code: str
    ndcg_at_k: float
    mrr_at_k: float
    recall_at_k: float
    relevant_count: int
    retrieved_count: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class EvalSuiteReport:
    """Aggregated offline evaluation report across a query suite."""

    generation_id: int
    config_hash: str
    k: int
    total_queries: int
    valid_queries: int
    empty_relevant_count: int
    tombstoned_empty_count: int
    macro_ndcg: float
    macro_mrr: float
    macro_recall: float
    per_query: tuple[EvalQueryResult, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "config_hash": self.config_hash,
            "k": self.k,
            "total_queries": self.total_queries,
            "valid_queries": self.valid_queries,
            "empty_relevant_count": self.empty_relevant_count,
            "tombstoned_empty_count": self.tombstoned_empty_count,
            "macro_ndcg": round(self.macro_ndcg, 6),
            "macro_mrr": round(self.macro_mrr, 6),
            "macro_recall": round(self.macro_recall, 6),
            "per_query": [q.to_dict() for q in self.per_query],
        }
