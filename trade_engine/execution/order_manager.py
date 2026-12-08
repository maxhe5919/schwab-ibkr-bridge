"""
Race-safe Order Manager.

Design (read this before changing anything in here).
====================================================

The OMS is built on three rules. Most surprising bugs in execution systems
come from violating one of these:

  Rule 1 — Stream is the source of truth.
    Schwab ACCT_ACTIVITY events update `acked_status`; REST/get_order
    responses are *advisory*; if the stream later contradicts them, the
    stream wins. IBKR has no push stream wired here, so stream_health_loop
    polls its orders instead.

  Rule 2 — Exactly one in-flight broker mutation per order at any time.
    No "modify storm". If a new caller intent arrives while a mutation
    is in flight, we mutate `desired_*` and bump `desired_version`. The
    worker, on completing the current call, sees `desired_version` >
    `in_flight_version` and reconciles with one more call.

  Rule 3 — The caller never awaits a broker call.
    `submit()`, `cancel()`, `replace_price()`, and `replace_quantity()`
    mutate desired state and return immediately. The worker does all
    broker chatter off the caller's hot path.

Race scenarios this design defeats
----------------------------------

  R1 — Modify-vs-fill (the canonical horror).
       Caller sends modify; broker had already filled. Schwab can ACK
       the replace and *create a duplicate working order* at the new price.
       Defense: after every REPLACE response, the worker fires a one-shot
       GET watchdog (unthrottled). If the original is filled AND a new
       working order exists, the watchdog issues a PRIORITY-CANCEL on
       the duplicate.

  R2 — Cancel-vs-fill.
       Caller cancels; broker filled first. Cancel rejected with 4xx,
       BUT stream may also emit a fill event. We reconcile by trusting
       the stream: if `acked_status` is terminal-FILLED, the cancel was
       irrelevant. Local state is corrected.

  R3 — Modify-modify reordering.
       Two PUTs in flight, server processes them out of order.
       Defense: Rule 2 — only one in flight per order. Second intent
       collapses into the desired_* fields and goes after the first
       returns.

  R4 — Stream gap.
       Stream disconnects; fills happen during the gap.
       Defense: heartbeat task on the streamer. When silent > N seconds
       OR disconnected, the per-order workers start polling GET (unthrottled)
       every poll_interval. When the stream reconnects and confirms state,
       polling stops.

  R5 — Risk-increasing modify (special).
       Moving a stop FURTHER from market (riskier) via PUT carries the
       worst-case "duplicate working order" risk: a duplicate at a worse
       price is a real loss. For these, the OMS uses CANCEL-THEN-PLACE
       with a stream barrier — we wait for cancel confirmation before
       placing the new one. Slower by one round trip; safe.

  R6 — Ambiguous place (POST timeout after the broker accepted).
       The place response is lost but Schwab may hold a live working order.
       Marking it REJECTED would orphan that order and invite a duplicate
       resubmit. Defense: only a definitive broker 4xx maps to REJECTED;
       anything else marks the order UNKNOWN and the OMS reconciles by
       listing recent account orders (executor.find_order) until it can
       adopt the broker_order_id. cancel() on an unreconciled order stays
       pending until the id is known — never silently "locally canceled".

  R7 — Worker survival.
       A transient transport/5xx error on any mutation must NOT kill the
       per-order worker: a dead worker leaves a live broker order that can
       no longer be canceled or modified. Workers retry with bounded
       backoff and exit only on terminal state. A definitive 4xx on a
       modify freezes that desired_version (no hot-loop); any new caller
       intent re-enables reconciliation.

Calls (all non-blocking)
------------------------
  - submit(request)           -> returns client_order_id
  - cancel(client_order_id)
  - replace_price(client_order_id, limit_price=..., stop_price=...)
  - replace_quantity(client_order_id, qty)

Callbacks
---------
  - on_order_update(state)    # any state change
  - on_fill(state, fill)      # one per Fill record
  - on_closing_only(state)    # daily counter crossed the opening threshold

"""

from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import replace as dc_replace
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional

import requests

from trade_engine.brokers.base import BrokerExecutor
from trade_engine.brokers.schwab import SchwabExecutor, SchwabSubmissionLimitError
from trade_engine.data.store import SQLiteStore
from trade_engine.execution.schwab_gate import SchwabRateGate
from trade_engine.models import (
    BrokerName,
    ClosingOnlyState,
    Fill,
    ManagedOrderState,
    OrderPriority,
    OrderRequest,
    OrderStatus,
    OrderUpdate,
)


log = logging.getLogger(__name__)

OrderUpdateCallback = Callable[[ManagedOrderState], Awaitable[None] | None]
FillCallback = Callable[[ManagedOrderState, Fill], Awaitable[None] | None]
ClosingOnlyCallback = Callable[[ClosingOnlyState], Awaitable[None] | None]

# Bounded reconcile attempts immediately after an ambiguous place; after
# these, stream_health_loop keeps retrying at poll cadence.
AMBIGUOUS_PLACE_RECONCILE_ATTEMPTS = 5
# Cap for transient-failure retry backoff in the worker loop.
TRANSIENT_RETRY_MAX_SECONDS = 10.0


class NakedOrderError(ValueError):
    """Raised by ``OrderManager.submit()`` when ``require_protective_stop`` is
    enabled and an *opening* order arrives without a protective stop.

    The guard is structural: with it on, no caller can place a naked entry,
    because every order crosses ``submit()``. A helper in the calling code
    would not give this guarantee, since the caller could bypass it. Closing
    orders are always allowed so a position can always be exited. Subclasses ``ValueError`` so the rest of the stack treats it as a
    definitive (non-ambiguous) failure.
    """


class _RateGateDeadlineError(TimeoutError, ValueError):
    """Local rate-gate deadline expired before the request was sent to the broker."""


def _is_definitive_rejection(exc: BaseException) -> bool:
    """
    True when the broker definitively did NOT accept the mutation.

    - HTTP 4xx: the broker actively refused. The order is not on the book
      (place) / the mutation did not apply (modify/cancel).
    - ValueError / SchwabSubmissionLimitError / local rate-gate deadline:
      rejected locally before leaving this process.

    Everything else — timeouts, transport errors, HTTP 5xx — is AMBIGUOUS:
    the broker may have processed the request even though we never saw the
    response. Callers must treat ambiguous failures as "order may be live".
    """
    if isinstance(exc, (ValueError, SchwabSubmissionLimitError)):
        return True
    if isinstance(exc, requests.HTTPError):
        response = getattr(exc, "response", None)
        code = getattr(response, "status_code", None)
        return code is not None and 400 <= int(code) < 500
    return False


class OrderManager:
    """
    Per-order single-flight controller with modify/fill race defense.

    One instance per (broker, account). The caller holds a reference and
    sends non-blocking intents; the manager owns all broker chatter.
    """

    def __init__(
        self,
        executor: BrokerExecutor,
        *,
        broker_name: BrokerName,
        rate_gate: SchwabRateGate | None = None,
        watchdog_delay_seconds: float = 0.4,
        poll_interval_seconds: float = 0.5,
        retry_base_seconds: float = 0.5,
        require_protective_stop: bool = False,
        store: SQLiteStore | None = None,
        on_order_update: OrderUpdateCallback | None = None,
        on_fill: FillCallback | None = None,
        on_closing_only: ClosingOnlyCallback | None = None,
    ) -> None:
        self.executor = executor
        self.broker_name = broker_name
        self.rate_gate = rate_gate
        self.watchdog_delay_seconds = watchdog_delay_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self.retry_base_seconds = retry_base_seconds
        self.require_protective_stop = require_protective_stop
        self.store = store
        self._on_order_update = on_order_update
        self._on_fill = on_fill
        self._on_closing_only = on_closing_only

        # client_order_id -> state. The OMS owns mutation.
        self._orders: dict[str, ManagedOrderState] = {}
        # client_order_id -> per-order worker task
        self._workers: dict[str, asyncio.Task[None]] = {}
        # client_order_id -> asyncio.Event used to nudge worker
        self._nudges: dict[str, asyncio.Event] = {}
        # broker_order_id -> client_order_id mapping (populated after first ACK)
        self._broker_to_client: dict[str, str] = {}
        # superseded old broker_order_id -> client_order_id (after Schwab replace
        # assigns a new order id) so late fill notifications on the old id are
        # still captured without letting old-id CANCELED clobber the live order.
        self._replaced_broker_to_client: dict[str, str] = {}

        # Stream-gap state
        self._stream_alive = True
        self._stream_last_event_at: datetime | None = None

        # Wire rate-gate closing-only observer to our own callback
        if self.rate_gate and self._on_closing_only:
            self.rate_gate._closing_only_observer = self._on_closing_only  # type: ignore[assignment]

    # ------------------------------------------------------------------
    # Caller-facing API. All non-blocking.
    # ------------------------------------------------------------------

    def _enforce_protective_stop(self, request: OrderRequest) -> None:
        """Risk invariant: when enabled, an *opening* order must carry a stop.

        Enforced here — at the single chokepoint every order crosses — so the
        guarantee cannot be bypassed by any caller. Closing orders are exempt
        (you must always be able to exit; a standalone protective STOP is itself
        a closing order). Raises NakedOrderError, which subclasses ValueError.
        """
        if not self.require_protective_stop or request.is_closing:
            return
        bracket = request.bracket
        if bracket is None or not bracket.has_stop():
            raise NakedOrderError(
                f"opening order for {request.instrument.symbol} "
                f"({request.instruction.value} x{request.quantity}) has no protective stop; "
                "attach RiskBracket(stop_loss_stop=...) or submit it as a closing order"
            )

    def submit(self, request: OrderRequest) -> str:
        """
        Register a new order intent. Returns the client_order_id immediately.
        The worker submits to the broker asynchronously.

        Bracket orders (request.bracket is not None) are placed as one
        atomic broker call (Schwab TRIGGER/OCO or IBKR parent+children).
        The OMS tracks the parent's lifecycle; child fills come through
        as separate ManagedOrderState entries created when broker reports
        them.

        Raises NakedOrderError if require_protective_stop is enabled and this is
        an opening order without a protective stop.
        """
        self._enforce_protective_stop(request)
        client_order_id = request.client_order_id or f"coid-{uuid.uuid4().hex[:16]}"
        # Force-set the COID on the request for downstream tracing
        prepared = dc_replace(request, client_order_id=client_order_id)

        state = ManagedOrderState(
            client_order_id=client_order_id,
            request=prepared,
            desired_limit_price=prepared.limit_price,
            desired_stop_price=prepared.stop_price,
            desired_quantity=int(prepared.quantity),
        )
        self._orders[client_order_id] = state
        self._nudges[client_order_id] = asyncio.Event()
        # Kick off worker
        self._workers[client_order_id] = asyncio.create_task(
            self._worker_loop(client_order_id),
            name=f"oms-worker-{client_order_id}",
        )
        self._nudge(client_order_id, "submit")
        return client_order_id

    def _resolve_active_state(self, client_order_id: str) -> ManagedOrderState | None:
        """Follow R5 `replaced_by` links when an older order was canceled-then-replaced."""
        visited: set[str] = set()
        coid = client_order_id
        while coid and coid not in visited:
            visited.add(coid)
            state = self._orders.get(coid)
            if state is None:
                return None
            next_coid = state.request.metadata.get("replaced_by") if state.acked_status == OrderStatus.CANCELED else None
            if next_coid and next_coid in self._orders:
                coid = str(next_coid)
                continue
            return state
        return None

    def cancel(self, client_order_id: str) -> None:
        state = self._resolve_active_state(client_order_id)
        if state is None or state.is_terminal:
            return
        state.desired_cancel = True
        state.desired_version += 1
        self._nudge(state.client_order_id, "cancel")

    def replace_price(
        self,
        client_order_id: str,
        *,
        limit_price: float | None = None,
        stop_price: float | None = None,
    ) -> None:
        state = self._resolve_active_state(client_order_id)
        if state is None or state.is_terminal:
            return
        if limit_price is not None:
            state.desired_limit_price = limit_price
        if stop_price is not None:
            state.desired_stop_price = stop_price
        state.desired_version += 1
        self._nudge(state.client_order_id, "replace_price")

    def replace_quantity(self, client_order_id: str, qty: int) -> None:
        state = self._resolve_active_state(client_order_id)
        if state is None or state.is_terminal:
            return
        state.desired_quantity = int(qty)
        state.desired_version += 1
        self._nudge(state.client_order_id, "replace_quantity")

    def state(self, client_order_id: str) -> ManagedOrderState | None:
        return self._orders.get(client_order_id)

    def active_orders(self) -> list[ManagedOrderState]:
        return [s for s in self._orders.values() if not s.is_terminal]

    # ------------------------------------------------------------------
    # Stream entry point — broker streamers call this on every event
    # ------------------------------------------------------------------

    def ingest_order_update(self, update: OrderUpdate, *, from_stream: bool = True) -> None:
        """
        Called by broker streamers (Schwab ACCT_ACTIVITY today; IBKR later).
        This is the ONLY function that mutates `acked_*` fields.

        Per Rule 1, REST responses funnel through this too (via
        `_ingest_advisory`, with from_stream=False) — they update order state
        but NOT stream liveness. R4's silence detector must measure the real
        stream: if REST chatter (place/replace responses, our own fallback
        polling) refreshed the liveness clock, a dead ACCT_ACTIVITY socket
        would look "alive" for as long as we keep trading, which is exactly
        when missed fills hurt most.
        """
        if from_stream:
            self._stream_alive = True
            self._stream_last_event_at = datetime.now(timezone.utc)

        if self.store is not None:
            try:
                self.store.save_order_update(update)
            except Exception:
                log.exception("failed persisting order update %s to SQLiteStore", update.order_id)

        # Resolve client_order_id from broker_order_id (active or superseded), or vice versa
        update_oid = str(update.order_id) if update.order_id else ""
        coid = update.client_order_id if hasattr(update, "client_order_id") else None
        if coid is None and update_oid:
            coid = self._broker_to_client.get(update_oid) or self._replaced_broker_to_client.get(update_oid)
        if coid is None:
            # Heuristic: maybe `update.message` carries the client_order_id we set as orderRef
            return

        state = self._orders.get(coid)
        if state is None:
            return

        # Update broker_order_id mapping if first time seeing it
        if state.broker_order_id is None and update_oid:
            state.broker_order_id = update_oid
            self._broker_to_client[update_oid] = coid

        # Superseded broker_order_id guard (Schwab replace assigns a new broker id).
        # Routine CANCELED/REPLACED/EXPIRED/WORKING events for the old id must NEVER
        # clobber the live replacement order; ONLY fills on the old id (R1 race or
        # partial fill prior to replace) are applied.
        is_superseded_oid = bool(
            state.broker_order_id and update_oid and update_oid != str(state.broker_order_id)
        )
        if is_superseded_oid:
            has_new_fill = float(update.filled_quantity) > state.filled_quantity
            if update.status != OrderStatus.FILLED and not has_new_fill:
                return

        # Status monotonicity: terminal sticks. Once FILLED/CANCELED/REJECTED/EXPIRED
        # is seen, ignore any later non-terminal events (which would be REST stale).
        if state.acked_status.is_terminal and not update.status.is_terminal:
            return

        prev_filled = state.filled_quantity
        if not is_superseded_oid or update.status == OrderStatus.FILLED:
            state.acked_status = update.status
        state.filled_quantity = max(prev_filled, float(update.filled_quantity))
        if update.avg_fill_price is not None:
            state.avg_fill_price = float(update.avg_fill_price)
        state.last_broker_event_at = update.updated_at

        # Synthesize a Fill record for the incremental filled quantity if
        # the broker didn't break out individual fills.
        incremental = state.filled_quantity - prev_filled
        if incremental > 0:
            fill = Fill(
                fill_id=f"{update.order_id}-{int(state.filled_quantity)}-{uuid.uuid4().hex[:8]}",
                quantity=incremental,
                price=state.avg_fill_price or 0.0,
                timestamp=update.updated_at,
            )
            state.fills.append(fill)
            self._invoke_fill_cb(state, fill)

        self._invoke_update_cb(state)

        # Nudge worker — if there was an in-flight modify and we just observed
        # a terminal state, the worker needs to clean up and exit.
        self._nudge(coid, f"ingest({state.acked_status.value})")

    # ------------------------------------------------------------------
    # Per-order worker — the reconciliation engine
    # ------------------------------------------------------------------

    async def _worker_loop(self, coid: str) -> None:
        """
        R7: this worker exits ONLY on terminal state or engine shutdown.
        A worker that dies while its order may be live at the broker leaves
        that order unmanageable — cancel() and replace_*() would become
        silent no-ops. Transient errors retry with bounded backoff;
        definitive rejections of a modify freeze that intent version.
        """
        state = self._orders[coid]
        nudge = self._nudges[coid]
        consecutive_failures = 0

        # Initial PLACE. _dispatch_place classifies failures internally
        # (definitive -> REJECTED, ambiguous -> UNKNOWN + reconcile); an
        # exception escaping it is an internal bug, not a broker outcome.
        try:
            await self._dispatch_place(state)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("internal error during place for %s; order marked UNKNOWN", coid)
            if not state.is_terminal:
                state.acked_status = OrderStatus.UNKNOWN
                self._invoke_update_cb(state)

        # Main reconcile loop
        while not state.is_terminal:
            await nudge.wait()
            nudge.clear()

            if state.is_terminal:
                break

            try:
                await self._reconcile_step(state)
                consecutive_failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if _is_definitive_rejection(exc):
                    # The broker refused this mutation; the order itself is
                    # still whatever the stream last said. Freeze this exact
                    # intent so we don't hot-loop a doomed call; any new
                    # caller intent bumps desired_version and re-enables.
                    state.failed_desired_version = state.desired_version
                    log.error(
                        "mutation definitively rejected for %s (desired_version=%d): %s",
                        coid,
                        state.desired_version,
                        exc,
                    )
                    self._invoke_update_cb(state)
                else:
                    consecutive_failures += 1
                    delay = min(
                        self.retry_base_seconds * (2 ** consecutive_failures),
                        TRANSIENT_RETRY_MAX_SECONDS,
                    )
                    log.warning(
                        "transient dispatch failure for %s (attempt %d, retry in %.2fs): %s",
                        coid,
                        consecutive_failures,
                        delay,
                        exc,
                    )
                    await asyncio.sleep(delay)
                    self._nudge(coid, "transient-retry")

    async def _reconcile_step(self, state: ManagedOrderState) -> None:
        """One reconciliation pass: find-order, then cancel, then modify."""
        # R6: ambiguous-place orphan — we must learn the broker_order_id
        # before any mutation can be dispatched safely.
        if state.broker_order_id is None and state.acked_status == OrderStatus.UNKNOWN:
            await self._try_find_order(state)
            if state.broker_order_id is None:
                return  # still unreconciled; desired_* intents stay pending

        # desired_cancel beats everything else. NOT gated on is_active:
        # an UNKNOWN-but-reconciled order must still be cancelable.
        if state.desired_cancel and not state.is_terminal:
            await self._dispatch_cancel(state)
            return

        if self._needs_modify(state) and state.acked_status.is_active:
            if self._is_risk_increasing_stop_move(state):
                await self._dispatch_cancel_then_place(state)
            else:
                await self._dispatch_replace(state)

    # ------------------------------------------------------------------
    # Dispatcher steps — each acquires the rate gate, calls the broker,
    # records the response, and arms watchdogs as appropriate.
    # ------------------------------------------------------------------

    async def _dispatch_place(self, state: ManagedOrderState) -> None:
        priority = OrderPriority.CLOSE if state.request.is_closing else OrderPriority.OPEN
        try:
            await self._gate_acquire(state, priority, "place")
        except asyncio.CancelledError:
            raise
        except (SchwabSubmissionLimitError, TimeoutError, ValueError) as exc:
            # Blocked locally by the rate gate before the broker was ever called.
            log.warning("place blocked by local rate gate for %s: %s", state.client_order_id, exc)
            state.acked_status = OrderStatus.REJECTED
            self._invoke_update_cb(state)
            return
        state.inflight_intent_id = uuid.uuid4().hex
        state.inflight_started_at = datetime.now(timezone.utc)
        state.inflight_kind = "PLACE"
        state.in_flight_version = state.desired_version
        try:
            update = await self.executor.place_order(state.request, wait=False)
            if not update.order_id and not update.status.is_terminal:
                log.error(
                    "AMBIGUOUS place response for %s — broker returned empty order_id; reconciling",
                    state.client_order_id,
                )
                state.acked_status = OrderStatus.UNKNOWN
                self._invoke_update_cb(state)
                await self._reconcile_ambiguous_place(state)
                return
            # Treat as advisory; stream will confirm
            self._ingest_advisory(state, update)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Do not refund the daily Schwab counter in either branch. A
            # timeout or transport exception can happen after Schwab received
            # the order; over-counting is safer than under-counting.
            if _is_definitive_rejection(exc):
                # Broker actively said no (4xx), or the payload never left
                # this process (ValueError). The order is NOT on the book.
                log.warning("place rejected for %s: %s", state.client_order_id, exc)
                state.acked_status = OrderStatus.REJECTED
                self._invoke_update_cb(state)
                return
            # R6 — AMBIGUOUS: timeout/transport/5xx. Schwab may have accepted
            # the order even though we never saw the response. Marking it
            # REJECTED here would orphan a live working order and invite the
            # caller to resubmit (doubled position). Mark UNKNOWN and
            # reconcile by listing recent account orders.
            log.error(
                "AMBIGUOUS place failure for %s — order may be live at the broker; reconciling: %s",
                state.client_order_id,
                exc,
            )
            state.acked_status = OrderStatus.UNKNOWN
            self._invoke_update_cb(state)
            await self._reconcile_ambiguous_place(state)
        finally:
            state.inflight_intent_id = None
            state.inflight_kind = None

    async def _reconcile_ambiguous_place(self, state: ManagedOrderState) -> bool:
        """
        R6 recovery: after an ambiguous place failure, try to find the order
        at the broker. Bounded immediate attempts with backoff; afterwards
        stream_health_loop keeps retrying at poll cadence, so giving up here
        does NOT mean the order is presumed dead.
        """
        for attempt in range(AMBIGUOUS_PLACE_RECONCILE_ATTEMPTS):
            await asyncio.sleep(min(self.retry_base_seconds * (2 ** attempt), 5.0))
            if state.broker_order_id is not None or state.is_terminal:
                return True
            if await self._try_find_order(state):
                return True
        log.error(
            "UNRECONCILED ambiguous place for %s after %d attempts; status stays UNKNOWN "
            "and stream_health_loop keeps searching — do NOT assume this order is dead",
            state.client_order_id,
            AMBIGUOUS_PLACE_RECONCILE_ATTEMPTS,
        )
        return False

    async def _try_find_order(self, state: ManagedOrderState) -> bool:
        """Single find_order attempt; adopts the broker id on success."""
        try:
            update = await self.executor.find_order(
                state.request,
                placed_after=state.created_at,
                exclude_order_ids=set(self._broker_to_client),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("find_order failed for %s: %s", state.client_order_id, exc)
            return False
        if update is None:
            return False
        log.warning(
            "reconciled ambiguous place %s -> broker order %s (%s)",
            state.client_order_id,
            update.order_id,
            update.status.value,
        )
        self._ingest_advisory(state, update)
        return state.broker_order_id is not None

    async def _dispatch_replace(self, state: ManagedOrderState) -> None:
        await self._gate_acquire(state, OrderPriority.MODIFY, "replace")
        state.inflight_intent_id = uuid.uuid4().hex
        state.inflight_started_at = datetime.now(timezone.utc)
        state.inflight_kind = "REPLACE"
        state.in_flight_version = state.desired_version

        new_request = dc_replace(
            state.request,
            limit_price=state.desired_limit_price,
            stop_price=state.desired_stop_price,
            quantity=int(state.desired_quantity or state.request.quantity),
        )
        # Capture the broker_order_id BEFORE the replace lands so we can
        # check it for a duplicate later (R1 defense).
        old_oid = state.broker_order_id
        try:
            if old_oid is None:
                # Edge case: trying to modify before broker ACK landed.
                # Re-nudge after stream catches up.
                return
            update = await self.executor.replace_order(old_oid, new_request)
            # Schwab "replace" semantics: the response often contains a
            # NEW broker_order_id. Update our mapping BEFORE ingesting the
            # advisory so `ingest_order_update` treats `new_oid` as the active id
            # (not a superseded id) while keeping `old_oid` tracked for late fills.
            new_oid = str(update.order_id) if update.order_id else None
            if new_oid and new_oid != old_oid:
                state.broker_order_id = new_oid
                self._broker_to_client.pop(old_oid, None)
                self._replaced_broker_to_client[old_oid] = state.client_order_id
                self._broker_to_client[new_oid] = state.client_order_id
            self._ingest_advisory(state, update)
            if update.status.is_terminal:
                return
            # CRITICAL: update state.request to reflect what the broker now
            # holds. Without this, _needs_modify keeps returning True and the
            # worker loops forever replaying the same modify.
            state.request = new_request
            # Arm the R1 watchdog: pass BOTH the old and the new IDs so it
            # can hunt for a duplicate working order at the new price.
            asyncio.create_task(
                self._modify_fill_watchdog(state, old_oid=old_oid, new_oid=new_oid)
            )
        finally:
            state.inflight_intent_id = None
            state.inflight_kind = None
            # If the caller mutated desired during the call, nudge ourselves
            if state.desired_version > (state.in_flight_version or 0):
                self._nudge(state.client_order_id, "post-replace-divergence")

    async def _dispatch_cancel(self, state: ManagedOrderState) -> None:
        if state.broker_order_id is None:
            if state.acked_status == OrderStatus.UNKNOWN:
                # R6: ambiguous-place orphan. The order may be live at the
                # broker under an id we don't know yet — a local CANCELED here
                # would be a lie. desired_cancel stays set; once reconciliation
                # finds the id, the next nudge dispatches a real cancel.
                log.warning(
                    "cancel deferred for %s: ambiguous place not yet reconciled",
                    state.client_order_id,
                )
                return
            # Never reached the broker — local cancel is enough (and costs
            # no rate-gate token).
            state.acked_status = OrderStatus.CANCELED
            self._invoke_update_cb(state)
            return
        # Cancels jump the queue with priority=CANCEL
        await self._gate_acquire(state, OrderPriority.CANCEL, "cancel")
        state.inflight_intent_id = uuid.uuid4().hex
        state.inflight_started_at = datetime.now(timezone.utc)
        state.inflight_kind = "CANCEL"
        try:
            update = await self.executor.cancel_order(state.broker_order_id)
            self._ingest_advisory(state, update)
        finally:
            state.inflight_intent_id = None
            state.inflight_kind = None

    async def _dispatch_cancel_then_place(self, state: ManagedOrderState) -> None:
        """
        R5 defense for risk-increasing stop moves.
        We cancel and wait for stream-confirmed CANCELED before placing the
        new order. Costs two rate-limit tokens. Eliminates the duplicate-
        working-order risk completely.
        """
        state.inflight_kind = "CANCEL_THEN_PLACE"
        # Step 1: cancel and wait for stream confirmation
        await self._gate_acquire(state, OrderPriority.CANCEL, "cancel_then_place:cancel")
        state.inflight_intent_id = uuid.uuid4().hex
        try:
            if state.broker_order_id is not None:
                update = await self.executor.cancel_order(state.broker_order_id)
                self._ingest_advisory(state, update)
            # Wait up to 5s for terminal CANCELED on the stream
            await self._await_terminal(state, timeout=5.0)
        finally:
            state.inflight_intent_id = None

        # Step 2: place the new order with updated price/qty as a FRESH logical
        # order. The old client_order_id is terminal at this point; we don't
        # reuse it. submit() handles the new worker, rate gate, and watchdogs.
        if state.acked_status != OrderStatus.CANCELED:
            if state.acked_status == OrderStatus.FILLED:
                # Filled mid-cancel — replacement is unnecessary.
                state.inflight_kind = None
                return
            # Cancel confirmation never arrived. If the
            # cancel actually landed at the broker, this order (possibly a
            # protective stop) is GONE with no replacement placed. Do not
            # stay silent about it.
            log.error(
                "R5 cancel-then-place for %s stalled: no terminal confirmation after cancel "
                "(status=%s). If the cancel landed, the order is gone WITHOUT a replacement — "
                "verify exposure manually",
                state.client_order_id,
                state.acked_status.value,
            )
            state.inflight_kind = None
            return
        new_metadata = dict(state.request.metadata)
        new_metadata.pop("replaced_by", None)
        new_request = dc_replace(
            state.request,
            limit_price=state.desired_limit_price,
            stop_price=state.desired_stop_price,
            quantity=int(state.desired_quantity or state.request.quantity),
            client_order_id=f"coid-{uuid.uuid4().hex[:16]}",
            metadata=new_metadata,
        )
        state.inflight_kind = None
        # The new order is a separate ManagedOrderState with its own worker.
        new_coid = self.submit(new_request)
        # Annotate the old state so external observers can follow the chain.
        state.request.metadata["replaced_by"] = new_coid
        self._invoke_update_cb(state)

    # ------------------------------------------------------------------
    # Watchdogs
    # ------------------------------------------------------------------

    async def _modify_fill_watchdog(
        self,
        state: ManagedOrderState,
        *,
        old_oid: str | None,
        new_oid: str | None,
    ) -> None:
        """
        R1 defense. After a REPLACE returns, run one GET (unthrottled) to
        detect a modify-vs-fill duplicate:

          Scenario:
            - Original order #A was modified.
            - In flight, #A filled at the OLD price.
            - Schwab still ACKed the modify and produced #B at the NEW price.
            - Net effect: we have a FILL we didn't expect AND a working order
              #B we never wanted.

          Defense:
            1. GET old #A — if FILLED, we got the fill at the old price.
            2. GET new #B — if also active/working, this is the duplicate;
               issue a priority CANCEL on it.

        GET is unthrottled on Schwab; cancel uses CANCEL priority.
        """
        await asyncio.sleep(self.watchdog_delay_seconds)
        try:
            if old_oid is None:
                return
            # Inspect the old order's true terminal status (stream may not have
            # arrived yet — this is the whole point).
            try:
                old_update = await self.executor.get_order(str(old_oid))
                same_id = new_oid is None or str(new_oid) == str(old_oid)
                old_had_fill = (
                    old_update.status == OrderStatus.FILLED
                    or float(old_update.filled_quantity) > state.filled_quantity
                )
                # Only ingest old_oid when it is still the active id OR when it
                # actually filled (R1 modify-vs-fill race). On a normal Schwab
                # replace, old_oid transitions to CANCELED/REPLACED and must NOT
                # kill the live replacement order `new_oid`.
                if same_id or old_had_fill:
                    self._ingest_advisory(state, old_update)
                if old_update.status == OrderStatus.FILLED and new_oid and new_oid != old_oid:
                    # Old filled, new exists — check duplicate.
                    try:
                        new_update = await self.executor.get_order(str(new_oid))
                        if new_update.status.is_active:
                            log.error(
                                "R1 duplicate detected for %s: old %s FILLED, new %s active; "
                                "priority-cancelling the duplicate",
                                state.client_order_id,
                                old_oid,
                                new_oid,
                            )
                            # Priority cancel the duplicate (R1 cleanup).
                            if self.rate_gate is not None:
                                await self.rate_gate.acquire(
                                    priority=OrderPriority.CANCEL,
                                    closing=True,
                                    label=f"watchdog_cancel_dup:{new_oid}",
                                )
                            await self.executor.cancel_order(str(new_oid))
                    except Exception:
                        log.exception(
                            "R1 watchdog FAILED to cancel suspected duplicate %s for %s — "
                            "a duplicate working order may be live; inspect manually",
                            new_oid,
                            state.client_order_id,
                        )
            except Exception as exc:
                log.warning(
                    "R1 watchdog GET failed for %s (old=%s): %s",
                    state.client_order_id,
                    old_oid,
                    exc,
                )
            state.last_watchdog_at = datetime.now(timezone.utc)
        except Exception:
            log.exception("R1 watchdog crashed for %s", state.client_order_id)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _needs_modify(self, state: ManagedOrderState) -> bool:
        # R7: this exact intent version was definitively rejected by the
        # broker — retrying it verbatim would hot-loop. A new caller
        # mutation bumps desired_version and re-enables reconciliation.
        if (
            state.failed_desired_version is not None
            and state.desired_version == state.failed_desired_version
        ):
            return False
        req = state.request
        if state.desired_limit_price is not None and req.limit_price != state.desired_limit_price:
            return True
        if state.desired_stop_price is not None and req.stop_price != state.desired_stop_price:
            return True
        if state.desired_quantity is not None and req.quantity != state.desired_quantity:
            return True
        return False

    def _is_risk_increasing_stop_move(self, state: ManagedOrderState) -> bool:
        """
        Heuristic: moving a stop AWAY from market (giving more room to lose)
        is risk-increasing. The OMS doesn't know live mid; but the caller
        can flag this. As a default, treat any stop_price modification as
        risk-sensitive enough to warrant cancel-then-place.

        Callers can disable by overriding this method or by sending
        replaces that only touch limit_price.
        """
        return (
            state.desired_stop_price is not None
            and state.request.stop_price is not None
            and state.desired_stop_price != state.request.stop_price
        )

    def _ingest_advisory(self, state: ManagedOrderState, update: OrderUpdate) -> None:
        """
        REST response handler. Funnels through ingest_order_update so that
        callback/state mutation logic stays in one place. The terminal-stickiness
        rule inside ingest_order_update ensures a stream-confirmed FILLED can
        never be overwritten by a stale "WORKING" REST response.
        """
        if not update.order_id:
            return
        if update.client_order_id is None:
            update.client_order_id = state.client_order_id
        self.ingest_order_update(update, from_stream=False)

    async def _await_terminal(self, state: ManagedOrderState, *, timeout: float) -> None:
        start = asyncio.get_running_loop().time()
        nudge = self._nudges[state.client_order_id]
        while not state.is_terminal:
            remaining = timeout - (asyncio.get_running_loop().time() - start)
            if remaining <= 0:
                return
            try:
                await asyncio.wait_for(nudge.wait(), timeout=remaining)
                nudge.clear()
            except asyncio.TimeoutError:
                return

    def _nudge(self, coid: str, reason: str) -> None:
        nudge = self._nudges.get(coid)
        if nudge is not None:
            nudge.set()

    async def _gate_acquire(self, state: ManagedOrderState, priority: OrderPriority, label: str) -> None:
        if self.rate_gate is None:
            return
        deadline = None
        if state.request.metadata.get("deadline_seconds"):
            deadline = float(state.request.metadata["deadline_seconds"])
        try:
            await self.rate_gate.acquire(
                priority=priority,
                closing=True if priority == OrderPriority.CANCEL else state.request.is_closing,
                label=f"{label}:{state.client_order_id}",
                deadline_seconds=deadline,
            )
        except asyncio.TimeoutError as exc:
            raise _RateGateDeadlineError(
                f"rate gate deadline ({deadline}s) expired before sending {label}:{state.client_order_id}"
            ) from exc

    def _refund_gate(self, reason: str) -> None:
        if self.rate_gate is not None:
            self.rate_gate.release_failed(reason=reason)

    def _invoke_update_cb(self, state: ManagedOrderState) -> None:
        cb = self._on_order_update
        if cb is None:
            return
        try:
            result = cb(state)
            if asyncio.iscoroutine(result):
                asyncio.create_task(result)
        except Exception:
            log.exception("order-update callback raised for %s", state.client_order_id)

    def _invoke_fill_cb(self, state: ManagedOrderState, fill: Fill) -> None:
        cb = self._on_fill
        if cb is None:
            return
        try:
            result = cb(state, fill)
            if asyncio.iscoroutine(result):
                asyncio.create_task(result)
        except Exception:
            log.exception("fill callback raised for %s", state.client_order_id)

    # ------------------------------------------------------------------
    # Stream-gap detection + REST poller fallback
    # ------------------------------------------------------------------

    async def stream_health_loop(self, *, silence_seconds: float = 5.0) -> None:
        """
        Run alongside the broker streamer. If no STREAM event has arrived in
        `silence_seconds`, REST-poll each active order until the stream comes
        back. GETs are unthrottled so this does not eat the budget.

        The baseline is loop start: a stream that NEVER delivers an event
        (dead from boot, or a lane with no stream wired — IBKR today) also
        triggers polling, making this the order-truth path of last resort.
        REST advisories do not refresh the liveness clock (see
        ingest_order_update), so polling continues until genuine stream
        events resume.
        """
        if self._stream_last_event_at is None:
            self._stream_last_event_at = datetime.now(timezone.utc)
        while True:
            await asyncio.sleep(silence_seconds / 2)
            last = self._stream_last_event_at
            elapsed = (datetime.now(timezone.utc) - last).total_seconds()
            if elapsed > silence_seconds:
                if self._stream_alive:
                    log.warning(
                        "order stream silent %.1fs; REST-polling active orders", elapsed
                    )
                self._stream_alive = False
                # Poll every active order once.
                for state in self.active_orders():
                    if state.broker_order_id is None:
                        # R6: keep searching for unreconciled ambiguous places.
                        if state.acked_status == OrderStatus.UNKNOWN:
                            found = await self._try_find_order(state)
                            if found and (state.desired_cancel or self._needs_modify(state)):
                                self._nudge(state.client_order_id, "health-reconciled")
                        continue
                    try:
                        update = await self.executor.get_order(state.broker_order_id)
                        self._ingest_advisory(state, update)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        log.warning(
                            "health poll failed for %s: %s", state.client_order_id, exc
                        )
            else:
                if not self._stream_alive:
                    log.info("order stream recovered after %.1fs gap", elapsed)
                self._stream_alive = True

    async def shutdown(self) -> None:
        for task in list(self._workers.values()):
            task.cancel()
        if self._workers:
            await asyncio.gather(*self._workers.values(), return_exceptions=True)
