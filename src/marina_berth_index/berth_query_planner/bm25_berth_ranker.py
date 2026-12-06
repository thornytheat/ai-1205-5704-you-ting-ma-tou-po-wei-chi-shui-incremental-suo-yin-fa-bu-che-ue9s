"""BM25 facility scoring, stabilized logsumexp calibration, RRF/Z-score fusion, and safe NDCG/MRR."""

from __future__ import annotations

import math
import re
from typing import Iterable, Sequence

from ..core.harbor_wal import ReasonCode
from ..draft_inverted_seg.contracts import BerthPostingDoc, SegmentSnapshot
from .contracts import EvalQueryResult

QUERY_TOKEN_RE = re.compile(r"[a-z0-9_]+")


def tokenize_query_text(query_text: str) -> list[str]:
    """Tokenize vessel facility requirement text into normalized index terms."""
    tokens: list[str] = []
    for raw in query_text.lower().split():
        cleaned = raw.strip(",.;:")
        if not cleaned:
            continue
        tokens.append(cleaned)
        for piece in QUERY_TOKEN_RE.findall(cleaned):
            if piece != cleaned and "_" not in cleaned:
                tokens.append(piece)
    return tokens


def stabilized_logsumexp(logits: Sequence[float]) -> float:
    """Compute log(sum(exp(x))) with max-shift stability against ±500 overflow/underflow."""
    if not logits:
        return float("-inf")
    peak = max(logits)
    if math.isinf(peak):
        return peak
    shifted_sum = sum(math.exp(x - peak) for x in logits)
    return peak + math.log(shifted_sum)


def stabilized_softmax(logits: Sequence[float], temperature: float = 1.0) -> list[float]:
    """Compute calibrated probabilities without NaN/Inf on extreme logits."""
    if not logits:
        return []
    safe_temp = max(1e-6, float(temperature))
    scaled = [float(x) / safe_temp for x in logits]
    lse = stabilized_logsumexp(scaled)
    probs = [math.exp(x - lse) for x in scaled]
    total = sum(probs)
    if total <= 0.0 or not math.isfinite(total):
        uniform = 1.0 / len(logits)
        return [uniform for _ in logits]
    return [p / total for p in probs]


def zscore_normalize(values: Sequence[float]) -> list[float]:
    """Welford single-pass mean/variance Z-score normalization safe for zero variance."""
    n = len(values)
    if n == 0:
        return []
    if n == 1:
        return [0.0]
    mean = 0.0
    m2 = 0.0
    for idx, val in enumerate(values, start=1):
        delta = val - mean
        mean += delta / idx
        m2 += delta * (val - mean)
    variance = m2 / n
    if variance <= 1e-12:
        return [0.0 for _ in values]
    std = math.sqrt(variance)
    return [(val - mean) / std for val in values]


def compute_draft_fit_score(
    doc: BerthPostingDoc,
    vessel_draft_m: float,
    vessel_loa_m: float,
    vessel_beam_m: float,
    keel_clearance_m: float = 0.35,
) -> float:
    """Score physical berth clearance: rewards tight safe fit without wasted superyacht capacity."""
    min_safe_draft = vessel_draft_m + keel_clearance_m
    draft_margin = doc.draft_limit_m - min_safe_draft
    loa_margin = doc.loa_max_m - vessel_loa_m
    beam_margin = doc.beam_max_m - vessel_beam_m
    if draft_margin < -1e-9 or loa_margin < -1e-9 or beam_margin < -1e-9:
        return 0.0
    draft_efficiency = 1.0 / (1.0 + max(0.0, draft_margin))
    loa_efficiency = 1.0 / (1.0 + 0.15 * max(0.0, loa_margin))
    beam_efficiency = 1.0 / (1.0 + 0.25 * max(0.0, beam_margin))
    return 0.55 * draft_efficiency + 0.25 * loa_efficiency + 0.20 * beam_efficiency


def compute_shorepower_match_score(
    doc: BerthPostingDoc,
    required_shorepower: str,
    window_start: int,
    window_end: int,
    offline_tiers: Iterable[str] = (),
) -> float:
    """Score shore-power tier availability and half-open stay window coverage."""
    offline_set = set(offline_tiers)
    available_tiers = [t for t in doc.shorepower if t not in offline_set]
    tier_score = 1.0 if required_shorepower in available_tiers else 0.0
    if tier_score == 0.0:
        return 0.0

    req_len = max(1, window_end - window_start)
    covered = 0
    for iv in doc.availability_intervals:
        s = int(iv["start_epoch"])
        e = int(iv["end_epoch"])
        if s < window_end and window_start < e:
            covered += min(e, window_end) - max(s, window_start)
    coverage_ratio = min(1.0, covered / req_len)
    redundancy_bonus = 0.1 * max(0, len(available_tiers) - 1)
    return min(1.2, 0.7 * tier_score + 0.4 * coverage_ratio + redundancy_bonus)


def compute_bm25_scores(
    snapshot: SegmentSnapshot,
    candidate_ids: Sequence[str],
    query_terms: Sequence[str],
    k1: float = 1.35,
    b: float = 0.72,
) -> dict[str, float]:
    """Compute BM25 facility text relevance scores over SegmentSnapshot postings."""
    scores = {bid: 0.0 for bid in candidate_ids}
    if not candidate_ids or not query_terms or not snapshot.docs:
        return scores

    num_docs = len(snapshot.docs)
    avg_dl = max(1e-9, snapshot.avg_doc_len)
    unique_terms = list(dict.fromkeys(query_terms))

    for term in unique_terms:
        postings = snapshot.facility_postings.get(term)
        if not postings:
            continue
        df = len(postings)
        idf = math.log(1.0 + (num_docs - df + 0.5) / (df + 0.5))
        for bid in candidate_ids:
            tf = postings.get(bid, 0)
            if tf <= 0:
                continue
            dl = snapshot.doc_lengths.get(bid, 0)
            denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
            scores[bid] += idf * ((tf * (k1 + 1.0)) / max(1e-9, denom))
    return scores


def fuse_multi_signal_scores(
    candidate_ids: Sequence[str],
    draft_scores: dict[str, float],
    shorepower_scores: dict[str, float],
    bm25_scores: dict[str, float],
    weights: dict[str, float] | None = None,
    rrf_k: int = 60,
    temperature: float = 1.0,
) -> dict[str, dict[str, float]]:
    """Fuse heterogeneous signals via RRF + Z-score calibration.

    RRF uses ordinal ranks per signal so multiplying any raw signal by a positive
    constant leaves both RRF scores and rank-order invariant.
    """
    if not candidate_ids:
        return {}

    w = weights or {"draft_fit": 0.4, "shorepower_match": 0.35, "bm25_facility": 0.25}
    signal_maps = {
        "draft_fit": draft_scores,
        "shorepower_match": shorepower_scores,
        "bm25_facility": bm25_scores,
    }

    rrf_accum = {bid: 0.0 for bid in candidate_ids}
    z_accum = {bid: 0.0 for bid in candidate_ids}

    for sig_name, sig_map in signal_maps.items():
        sig_weight = float(w.get(sig_name, 0.33))
        ranked_ids = sorted(
            candidate_ids,
            key=lambda bid: (-float(sig_map.get(bid, 0.0)), bid),
        )
        for rank_idx, bid in enumerate(ranked_ids, start=1):
            rrf_accum[bid] += sig_weight * (1.0 / (rrf_k + rank_idx))

        raw_vec = [float(sig_map.get(bid, 0.0)) for bid in candidate_ids]
        z_vec = zscore_normalize(raw_vec)
        for bid, z_val in zip(candidate_ids, z_vec):
            z_accum[bid] += sig_weight * z_val

    ordered_ids = sorted(
        candidate_ids,
        key=lambda bid: (-rrf_accum[bid], -z_accum[bid], bid),
    )
    logits = [rrf_accum[bid] * 100.0 for bid in ordered_ids]
    probs = stabilized_softmax(logits, temperature=temperature)

    fused: dict[str, dict[str, float]] = {}
    for bid, prob in zip(ordered_ids, probs):
        fused[bid] = {
            "rrf_score": rrf_accum[bid],
            "zscore_fused": z_accum[bid],
            "calibrated_prob": prob,
        }
    return fused


def evaluate_single_query_metrics(
    query_id: str,
    ranked_berth_ids: Sequence[str],
    relevant_berths: dict[str, float | int],
    k: int = 5,
    total_candidates_before_tombstone: int = 0,
) -> EvalQueryResult:
    """Compute NDCG@K, MRR@K, Recall@K safely on empty relevant or empty retrieved sets."""
    if not relevant_berths:
        return EvalQueryResult(
            query_id=query_id,
            status_code=ReasonCode.EMPTY_RELEVANT_SET,
            ndcg_at_k=0.0,
            mrr_at_k=0.0,
            recall_at_k=0.0,
            relevant_count=0,
            retrieved_count=len(ranked_berth_ids),
        )

    if not ranked_berth_ids and total_candidates_before_tombstone >= 0:
        return EvalQueryResult(
            query_id=query_id,
            status_code=ReasonCode.ALL_BERTHS_TOMBSTONED,
            ndcg_at_k=0.0,
            mrr_at_k=0.0,
            recall_at_k=0.0,
            relevant_count=len(relevant_berths),
            retrieved_count=0,
        )

    top_k = list(ranked_berth_ids[: max(1, k)])
    dcg = 0.0
    mrr = 0.0
    hits = 0
    for idx, bid in enumerate(top_k, start=1):
        rel = float(relevant_berths.get(bid, 0.0))
        if rel > 0.0:
            hits += 1
            if mrr == 0.0:
                mrr = 1.0 / idx
            dcg += (2.0 ** rel - 1.0) / math.log2(idx + 1.0)

    ideal_rels = sorted((float(v) for v in relevant_berths.values() if float(v) > 0.0), reverse=True)[: max(1, k)]
    idcg = sum((2.0 ** rel - 1.0) / math.log2(idx + 1.0) for idx, rel in enumerate(ideal_rels, start=1))
    ndcg = (dcg / idcg) if idcg > 0.0 else 0.0
    pos_total = sum(1 for v in relevant_berths.values() if float(v) > 0.0)
    recall = (hits / pos_total) if pos_total > 0 else 0.0

    return EvalQueryResult(
        query_id=query_id,
        status_code=ReasonCode.OK,
        ndcg_at_k=ndcg,
        mrr_at_k=mrr,
        recall_at_k=recall,
        relevant_count=pos_total,
        retrieved_count=len(top_k),
    )
