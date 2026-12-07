"""Idempotency guard ensuring each publish / recall / rollback order takes effect at most once.

A timed-out client retries the same order id. The first attempt runs the real
state transition and its response is stored; every subsequent retry with the
same order id returns the stored response verbatim instead of executing again.
A reused order id with a different request body is rejected rather than
silently applied to the wrong operation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .harbor_wal import HarborWalStore, IdempotentOrderRecord, MarinaIndexError, ReasonCode, compute_digest


@dataclass(frozen=True)
class IdempotencyDecision:
    """First-execution vs. replay verdict for an idempotent order."""

    order_id: str
    order_kind: str
    request_digest: str
    replay: bool
    stored: IdempotentOrderRecord | None


def canonical_request_digest(order_kind: str, request_payload: dict[str, Any]) -> str:
    """Deterministic digest of the effective request body for an idempotent order."""
    return compute_digest({"order_kind": order_kind, "request": request_payload})


class IdempotencyGuard:
    """Mediate exactly-once execution around the publish, recall, and rollback entries."""

    def __init__(self, store: HarborWalStore) -> None:
        self._store = store

    def begin(
        self,
        order_id: str | None,
        order_kind: str,
        request_payload: dict[str, Any],
    ) -> IdempotencyDecision | None:
        """Return None when no order id is supplied, otherwise a replay or fresh-start decision."""
        if order_id is None or not str(order_id).strip():
            return None
        normalized_id = str(order_id).strip()
        request_digest = canonical_request_digest(order_kind, request_payload)
        stored = self._store.get_idempotent_order(normalized_id)
        if stored is None:
            return IdempotencyDecision(
                order_id=normalized_id,
                order_kind=order_kind,
                request_digest=request_digest,
                replay=False,
                stored=None,
            )
        if stored.request_digest != request_digest:
            raise MarinaIndexError(
                ReasonCode.IDEMPOTENCY_KEY_REUSED,
                (
                    f"Order id {normalized_id} was already committed with a different request "
                    f"(stored_digest={stored.request_digest}, incoming_digest={request_digest})"
                ),
            )
        return IdempotencyDecision(
            order_id=normalized_id,
            order_kind=order_kind,
            request_digest=request_digest,
            replay=True,
            stored=stored,
        )

    def complete(
        self,
        decision: IdempotencyDecision | None,
        response: dict[str, Any],
        response_status: int,
    ) -> dict[str, Any]:
        """Persist the first-execution response, or return the stored response on replay."""
        if decision is None:
            return response
        if decision.replay:
            assert decision.stored is not None
            replayed = dict(decision.stored.response)
            replayed["idempotent_replay"] = True
            replayed["idempotent_order_id"] = decision.order_id
            replayed["replay_reason_code"] = ReasonCode.IDEMPOTENT_REPLAY
            return replayed
        stored = self._store.save_idempotent_order(
            order_id=decision.order_id,
            order_kind=decision.order_kind,
            request_digest=decision.request_digest,
            response=response,
            response_status=response_status,
        )
        # A racing first attempt may have inserted the same order id first.
        if not stored:
            existing = self._store.get_idempotent_order(decision.order_id)
            assert existing is not None
            if existing.request_digest != decision.request_digest:
                raise MarinaIndexError(
                    ReasonCode.IDEMPOTENCY_KEY_REUSED,
                    f"Order id {decision.order_id} was concurrently committed with another request",
                )
            replayed = dict(existing.response)
            replayed["idempotent_replay"] = True
            replayed["idempotent_order_id"] = decision.order_id
            replayed["replay_reason_code"] = ReasonCode.IDEMPOTENT_REPLAY
            return replayed
        annotated = dict(response)
        annotated["idempotent_replay"] = False
        annotated["idempotent_order_id"] = decision.order_id
        return annotated
