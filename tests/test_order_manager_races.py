"""
Race-test harness for the OrderManager (R1-R7).

These tests exercise the OMS against a scriptable FakeBrokerExecutor that can
inject timeouts, transport errors, out-of-order events, duplicate orders on
replace, and stream death — the failure modes the OMS docstring claims to
defeat. Every claim in that docstring should have a test here.

Run:  python -m unittest tests.test_order_manager_races -v
"""

from __future__ import annotations

import asyncio
import unittest
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

import requests

from trade_engine.brokers.base import BrokerExecutor
from trade_engine.brokers.schwab import SchwabSubmissionLimitError
from trade_engine.execution.order_manager import OrderManager
from trade_engine.models import (
    BrokerName,
    Instrument,
    OrderRequest,
    OrderStatus,
    OrderType,
    OrderUpdate,
    TradeInstruction,
)


# ---------------------------------------------------------------------------
# Fake executor
# ---------------------------------------------------------------------------


def upd(
    order_id: str,
    status: OrderStatus,
    *,
    filled: float = 0.0,
    avg: float | None = None,
    coid: str | None = None,
) -> OrderUpdate:
    return OrderUpdate(
        broker=BrokerName.SCHWAB,
        order_id=str(order_id),
        status=status,
        filled_quantity=filled,
        avg_fill_price=avg,
        client_order_id=coid,
    )


def http_error(code: int, text: str = "err") -> requests.HTTPError:
    exc = requests.HTTPError(f"{code} {text}")

    class _Resp:
        status_code = code

    exc.response = _Resp()
    return exc


class FakeBrokerExecutor(BrokerExecutor):
    """
    Scriptable broker. Each op pops the next scripted outcome (an OrderUpdate
    to return, an Exception to raise, or a zero-arg callable producing either).
    Empty script -> a sane default. Also records every call and detects
    overlapping mutations per order id (Rule 2 violations).
    """

    def __init__(self) -> None:
        self.place_script: deque[Any] = deque()
        self.replace_script: deque[Any] = deque()
        self.cancel_script: deque[Any] = deque()
        self.get_script: dict[str, deque[Any]] = {}
        self.find_script: deque[Any] = deque()
        self.calls: list[tuple[str, str]] = []
        self.delay_seconds: dict[str, float] = {}
        self.overlap_violations: list[str] = []
        self._inflight: dict[str, int] = {}
        self._oid = 0

    def next_oid(self) -> str:
        self._oid += 1
        return f"B{self._oid}"

    async def _run(self, op: str, key: str, script: deque[Any], default: Callable[[], OrderUpdate]) -> OrderUpdate:
        self.calls.append((op, key))
        if op in {"place", "replace", "cancel"}:
            if self._inflight.get(key, 0) > 0:
                self.overlap_violations.append(f"{op}:{key}")
            self._inflight[key] = self._inflight.get(key, 0) + 1
        try:
            await asyncio.sleep(self.delay_seconds.get(op, 0.0))
            item = script.popleft() if script else default()
            if callable(item) and not isinstance(item, OrderUpdate):
                item = item()
            if isinstance(item, Exception):
                raise item
            return item
        finally:
            if op in {"place", "replace", "cancel"}:
                self._inflight[key] -= 1

    async def connect(self) -> None:  # pragma: no cover - trivial
        return None

    async def disconnect(self) -> None:  # pragma: no cover - trivial
        return None

    async def place_order(
        self, request: OrderRequest, *, wait: bool = False, timeout: float | None = None
    ) -> OrderUpdate:
        key = request.client_order_id or "?"
        return await self._run(
            "place",
            key,
            self.place_script,
            lambda: upd(self.next_oid(), OrderStatus.ACCEPTED, coid=request.client_order_id),
        )

    async def replace_order(self, order_id: str, request: OrderRequest) -> OrderUpdate:
        return await self._run(
            "replace",
            str(order_id),
            self.replace_script,
            lambda: upd(self.next_oid(), OrderStatus.WORKING, coid=request.client_order_id),
        )

    async def cancel_order(self, order_id: str) -> OrderUpdate:
        return await self._run(
            "cancel",
            str(order_id),
            self.cancel_script,
            lambda: upd(order_id, OrderStatus.CANCELED),
        )

    async def get_order(self, order_id: str) -> OrderUpdate:
        script = self.get_script.setdefault(str(order_id), deque())
        return await self._run("get", str(order_id), script, lambda: upd(order_id, OrderStatus.WORKING))

    async def wait_for_order(self, order_id: str, *, timeout: float | None = None) -> OrderUpdate:
        return await self.get_order(order_id)

    async def find_order(
        self,
        request: OrderRequest,
        *,
        placed_after: datetime,
        exclude_order_ids: set[str] | None = None,
    ) -> OrderUpdate | None:
        self.calls.append(("find", request.client_order_id or "?"))
        if not self.find_script:
            return None
        item = self.find_script.popleft()
        if isinstance(item, Exception):
            raise item
        return item

    def count(self, op: str, key: str | None = None) -> int:
        return sum(1 for o, k in self.calls if o == op and (key is None or k == key))


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def limit_req(price: float = 100.0, qty: int = 1, symbol: str = "AAPL") -> OrderRequest:
    return OrderRequest(
        instrument=Instrument.equity(symbol),
        instruction=TradeInstruction.BUY,
        quantity=qty,
        order_type=OrderType.LIMIT,
        limit_price=price,
    )


def stop_req(stop: float = 95.0, qty: int = 1, symbol: str = "AAPL") -> OrderRequest:
    return OrderRequest(
        instrument=Instrument.equity(symbol),
        instruction=TradeInstruction.SELL,
        quantity=qty,
        order_type=OrderType.STOP,
        stop_price=stop,
    )


async def wait_until(predicate: Callable[[], bool], timeout: float = 3.0, message: str = "condition") -> None:
    loop = asyncio.get_running_loop()
    start = loop.time()
    while not predicate():
        if loop.time() - start > timeout:
            raise AssertionError(f"timed out waiting for {message}")
        await asyncio.sleep(0.01)


class OMSTestCase(unittest.IsolatedAsyncioTestCase):
    def make_oms(self, **kwargs: Any) -> tuple[OrderManager, FakeBrokerExecutor, list[OrderStatus]]:
        executor = FakeBrokerExecutor()
        status_history: list[OrderStatus] = []

        def on_update(state):  # sync callback; OMS supports both
            status_history.append(state.acked_status)

        rate_gate = kwargs.pop("rate_gate", None)
        user_cb = kwargs.pop("on_order_update", None)

        def combined_on_update(state):
            on_update(state)
            if user_cb is not None:
                return user_cb(state)
            return None

        oms = OrderManager(
            executor,
            broker_name=BrokerName.SCHWAB,
            rate_gate=rate_gate,
            watchdog_delay_seconds=0.05,
            retry_base_seconds=0.01,
            on_order_update=combined_on_update,
            **kwargs,
        )
        if not hasattr(self, "_oms_instances"):
            self._oms_instances: list[OrderManager] = []
        self._oms_instances.append(oms)
        self.oms = oms
        return oms, executor, status_history

    async def asyncTearDown(self) -> None:
        for oms in getattr(self, "_oms_instances", []):
            await oms.shutdown()


# ---------------------------------------------------------------------------
# R1 — modify-vs-fill duplicate
# ---------------------------------------------------------------------------


class TestR1ModifyVsFill(OMSTestCase):
    async def test_watchdog_cancels_duplicate_after_fill(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(limit_req(100.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        # Replace returns a NEW broker order id (Schwab semantics)…
        ex.replace_script.append(upd("B2", OrderStatus.WORKING))
        # …but the ORIGINAL filled while the PUT was in flight:
        ex.get_script["B1"] = deque([upd("B1", OrderStatus.FILLED, filled=1, avg=100.0)])
        # and the duplicate is alive at the new price:
        ex.get_script["B2"] = deque([upd("B2", OrderStatus.WORKING)])

        oms.replace_price(coid, limit_price=99.5)

        await wait_until(lambda: ex.count("cancel", "B2") == 1, message="watchdog duplicate cancel")
        state = oms.state(coid)
        self.assertEqual(state.acked_status, OrderStatus.FILLED)
        self.assertEqual(len(state.fills), 1)
        self.assertEqual(ex.overlap_violations, [])


# ---------------------------------------------------------------------------
# R2 — cancel-vs-fill, stream wins, terminal stickiness
# ---------------------------------------------------------------------------


class TestR2CancelVsFill(OMSTestCase):
    async def test_stream_fill_makes_cancel_irrelevant(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(limit_req())
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        oms.cancel(coid)
        # Stream FILLED arrives before the worker dispatches the cancel.
        oms.ingest_order_update(upd("B1", OrderStatus.FILLED, filled=1, avg=100.0))

        await wait_until(lambda: oms.state(coid).is_terminal, message="terminal")
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.FILLED)
        self.assertEqual(ex.count("cancel"), 0)  # cancel was never sent

    async def test_terminal_stickiness_ignores_stale_rest(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(limit_req())
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        oms.ingest_order_update(upd("B1", OrderStatus.FILLED, filled=1, avg=100.0))
        # Stale REST "WORKING" must not overwrite the stream's FILLED.
        oms.ingest_order_update(upd("B1", OrderStatus.WORKING), from_stream=False)
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.FILLED)

    async def test_incremental_fills_synthesized(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(limit_req(qty=2))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        oms.ingest_order_update(upd("B1", OrderStatus.PARTIALLY_FILLED, filled=1, avg=100.0))
        oms.ingest_order_update(upd("B1", OrderStatus.FILLED, filled=2, avg=100.0))
        state = oms.state(coid)
        self.assertEqual(len(state.fills), 2)
        self.assertEqual(sum(f.quantity for f in state.fills), 2)


# ---------------------------------------------------------------------------
# R3 — modify-modify collapse, single flight
# ---------------------------------------------------------------------------


class TestR3SingleFlight(OMSTestCase):
    async def test_rapid_modifies_collapse_to_latest(self) -> None:
        oms, ex, _ = self.make_oms()
        ex.delay_seconds["replace"] = 0.08
        coid = oms.submit(limit_req(100.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        oms.replace_price(coid, limit_price=99.5)
        await asyncio.sleep(0.03)  # first PUT now in flight
        oms.replace_price(coid, limit_price=99.0)
        oms.replace_price(coid, limit_price=98.5)  # collapses over 99.0

        await wait_until(
            lambda: oms.state(coid).request.limit_price == 98.5, message="desired price reconciled"
        )
        self.assertEqual(ex.count("replace"), 2)  # 99.5, then 98.5 — never 99.0
        self.assertEqual(ex.overlap_violations, [])


# ---------------------------------------------------------------------------
# R4 — stream-gap detection must measure the REAL stream
# ---------------------------------------------------------------------------


class TestR4StreamLiveness(OMSTestCase):
    async def test_advisories_do_not_refresh_liveness_clock(self) -> None:
        oms, ex, _ = self.make_oms()
        stale = datetime.now(timezone.utc) - timedelta(seconds=60)
        oms._stream_last_event_at = stale

        # REST advisory: must NOT touch the liveness clock.
        oms.ingest_order_update(upd("X1", OrderStatus.WORKING), from_stream=False)
        self.assertEqual(oms._stream_last_event_at, stale)

        # Genuine stream event: must refresh it.
        oms.ingest_order_update(upd("X1", OrderStatus.WORKING))
        self.assertGreater(oms._stream_last_event_at, stale)

    async def test_silent_stream_triggers_rest_polling(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(limit_req())
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        oms._stream_last_event_at = datetime.now(timezone.utc) - timedelta(seconds=60)
        ex.get_script["B1"] = deque([upd("B1", OrderStatus.FILLED, filled=1, avg=100.0)])

        health = asyncio.create_task(oms.stream_health_loop(silence_seconds=0.1))
        try:
            await wait_until(lambda: oms.state(coid).is_terminal, message="fill via polling")
            self.assertEqual(oms.state(coid).acked_status, OrderStatus.FILLED)
            self.assertFalse(oms._stream_alive)
        finally:
            health.cancel()


# ---------------------------------------------------------------------------
# R5 — risk-increasing stop move: cancel-then-place
# ---------------------------------------------------------------------------


class TestR5CancelThenPlace(OMSTestCase):
    async def test_stop_move_cancels_then_places_fresh_order(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(stop_req(95.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        oms.replace_price(coid, stop_price=93.0)

        await wait_until(
            lambda: oms.state(coid).request.metadata.get("replaced_by") is not None,
            message="replacement chain",
        )
        old = oms.state(coid)
        self.assertEqual(old.acked_status, OrderStatus.CANCELED)
        new_coid = old.request.metadata["replaced_by"]
        await wait_until(lambda: oms.state(new_coid).broker_order_id is not None, message="new place")
        self.assertEqual(oms.state(new_coid).request.stop_price, 93.0)
        self.assertEqual(ex.count("cancel", "B1"), 1)
        self.assertEqual(ex.count("replace"), 0)  # never a PUT for stop moves

    async def test_fill_mid_cancel_skips_replacement(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(stop_req(95.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        # DELETE raced a fill: executor reports FILLED instead of CANCELED.
        ex.cancel_script.append(upd("B1", OrderStatus.FILLED, filled=1, avg=95.0))
        oms.replace_price(coid, stop_price=93.0)

        await wait_until(lambda: oms.state(coid).is_terminal, message="terminal")
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.FILLED)
        self.assertEqual(ex.count("place"), 1)  # no replacement order
        self.assertNotIn("replaced_by", oms.state(coid).request.metadata)


# ---------------------------------------------------------------------------
# R6 — ambiguous place
# ---------------------------------------------------------------------------


class TestR6AmbiguousPlace(OMSTestCase):
    async def test_timeout_place_reconciles_instead_of_rejecting(self) -> None:
        oms, ex, history = self.make_oms()
        ex.place_script.append(requests.Timeout("simulated POST timeout"))
        ex.find_script.append(None)  # first probe: not visible yet
        ex.find_script.append(upd("B9", OrderStatus.WORKING))

        coid = oms.submit(limit_req(100.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B9", message="reconciled")

        self.assertNotIn(OrderStatus.REJECTED, history)  # the old bug
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.WORKING)
        self.assertGreaterEqual(ex.count("find"), 2)

        # The adopted order behaves normally afterwards (stream fill).
        oms.ingest_order_update(upd("B9", OrderStatus.FILLED, filled=1, avg=100.0))
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.FILLED)

    async def test_definitive_400_is_rejected_without_reconcile(self) -> None:
        oms, ex, _ = self.make_oms()
        ex.place_script.append(http_error(400, "validation"))

        coid = oms.submit(limit_req())
        await wait_until(lambda: oms.state(coid).is_terminal, message="rejection")
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.REJECTED)
        self.assertEqual(ex.count("find"), 0)

    async def test_cancel_deferred_until_reconciled(self) -> None:
        oms, ex, _ = self.make_oms()
        ex.place_script.append(requests.Timeout("simulated"))

        coid = oms.submit(limit_req())
        await wait_until(
            lambda: oms.state(coid).acked_status == OrderStatus.UNKNOWN, message="ambiguous"
        )

        # Cancel while unreconciled: must NOT be silently local-canceled.
        oms.cancel(coid)
        await asyncio.sleep(0.2)
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.UNKNOWN)
        self.assertEqual(ex.count("cancel"), 0)

        # Health loop reconciles -> deferred cancel goes out for real.
        ex.find_script.append(upd("B7", OrderStatus.WORKING))
        health = asyncio.create_task(oms.stream_health_loop(silence_seconds=0.1))
        try:
            await wait_until(lambda: ex.count("cancel", "B7") == 1, message="real cancel")
            await wait_until(lambda: oms.state(coid).is_terminal, message="canceled")
            self.assertEqual(oms.state(coid).acked_status, OrderStatus.CANCELED)
        finally:
            health.cancel()


# ---------------------------------------------------------------------------
# R7 — worker survival
# ---------------------------------------------------------------------------


class TestR7WorkerSurvival(OMSTestCase):
    async def test_transient_replace_errors_retry_and_order_stays_manageable(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(limit_req(100.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        ex.replace_script.append(requests.ConnectionError("blip 1"))
        ex.replace_script.append(requests.ConnectionError("blip 2"))
        ex.replace_script.append(upd("B2", OrderStatus.WORKING))

        oms.replace_price(coid, limit_price=99.0)
        await wait_until(lambda: oms.state(coid).request.limit_price == 99.0, message="retried replace")
        self.assertEqual(ex.count("replace"), 3)

        # The worker is still alive: cancel must go through.
        oms.cancel(coid)
        await wait_until(lambda: oms.state(coid).is_terminal, message="cancel after retries")
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.CANCELED)

    async def test_definitive_replace_rejection_freezes_intent_version(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(limit_req(100.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        ex.replace_script.append(http_error(422, "unprocessable"))
        oms.replace_price(coid, limit_price=99.0)
        await wait_until(
            lambda: oms.state(coid).failed_desired_version == oms.state(coid).desired_version,
            message="version frozen",
        )
        frozen_calls = ex.count("replace")
        await asyncio.sleep(0.15)  # no hot-loop: call count must not grow
        self.assertEqual(ex.count("replace"), frozen_calls)

        # A NEW intent re-enables reconciliation.
        ex.replace_script.append(upd("B2", OrderStatus.WORKING))
        oms.replace_price(coid, limit_price=98.0)
        await wait_until(lambda: oms.state(coid).request.limit_price == 98.0, message="new intent applied")
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.WORKING)


class TestOrderManagerRegressions(OMSTestCase):
    async def test_r1_normal_replace_old_canceled_does_not_kill_new_order(self) -> None:
        oms, ex, _ = self.make_oms()
        coid = oms.submit(limit_req(100.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        # Normal Schwab replace: B1 -> B2 (WORKING), and B1 reports CANCELED when watchdog polls it.
        ex.replace_script.append(upd("B2", OrderStatus.WORKING))
        ex.get_script["B1"] = deque([upd("B1", OrderStatus.CANCELED)])
        oms.replace_price(coid, limit_price=100.5)

        await wait_until(lambda: oms.state(coid).broker_order_id == "B2", message="replaced to B2")
        await wait_until(lambda: oms.state(coid).last_watchdog_at is not None, message="watchdog ran")

        # B2 MUST stay WORKING and manageable (old B1 CANCELED must not terminate B2!)
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.WORKING)
        self.assertFalse(oms.state(coid).is_terminal)

        # Late CANCELED stream event for superseded B1 must also be ignored.
        oms.ingest_order_update(upd("B1", OrderStatus.CANCELED))
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.WORKING)

        # Worker is still alive and can cancel B2.
        oms.cancel(coid)
        await wait_until(lambda: ex.count("cancel", "B2") == 1, message="cancel B2")
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.CANCELED)

    async def test_monotonic_filled_quantity_does_not_regress_or_double_fill(self) -> None:
        fills: list[float] = []
        oms, _, _ = self.make_oms(on_fill=lambda s, f: fills.append(f.quantity))
        coid = oms.submit(limit_req(100.0, qty=10))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        oms.ingest_order_update(upd("B1", OrderStatus.PARTIALLY_FILLED, filled=6.0, avg=100.0))
        # Out-of-order stale packet with lower filled quantity must NOT regress filled_quantity.
        oms.ingest_order_update(upd("B1", OrderStatus.PARTIALLY_FILLED, filled=2.0, avg=100.0))
        oms.ingest_order_update(upd("B1", OrderStatus.FILLED, filled=10.0, avg=100.0))

        self.assertEqual(oms.state(coid).filled_quantity, 10.0)
        self.assertEqual(fills, [6.0, 4.0])

    async def test_r5_metadata_not_shared_callback_notified_and_cancel_follows_chain(self) -> None:
        seen_replaced_by: list[str] = []

        def _on_upd(st) -> None:
            rb = st.request.metadata.get("replaced_by")
            if rb:
                seen_replaced_by.append(rb)

        oms, ex, _ = self.make_oms(on_order_update=_on_upd)
        coid = oms.submit(stop_req(95.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")

        oms.replace_price(coid, stop_price=93.0)
        await wait_until(
            lambda: "replaced_by" in oms.state(coid).request.metadata,
            message="replaced_by set",
        )
        old_state = oms.state(coid)
        new_coid = old_state.request.metadata["replaced_by"]
        new_state = oms.state(new_coid)
        await wait_until(lambda: new_state.broker_order_id == "B2", message="new order placed")

        # Replacement order's metadata must be independent (never self-referencing replaced_by)
        self.assertNotIn("replaced_by", new_state.request.metadata)
        self.assertIn(new_coid, seen_replaced_by)

        # Calling cancel() with the ORIGINAL coid follows replaced_by to cancel B2!
        oms.cancel(coid)
        await wait_until(lambda: new_state.acked_status == OrderStatus.CANCELED, message="new order canceled")
        self.assertEqual(ex.count("cancel", "B2"), 1)

    async def test_rate_gate_rejection_marks_place_rejected_and_freezes_replace(self) -> None:
        class _BlockingGate:
            def __init__(self, exc: Exception) -> None:
                self.exc = exc
                self.calls = 0

            async def acquire(self, **kwargs):
                self.calls += 1
                raise self.exc

        # 1. Place blocked by daily submission limit -> REJECTED (NOT UNKNOWN, zero find_order)
        gate_limit = _BlockingGate(SchwabSubmissionLimitError("daily limit reached"))
        oms, ex, _ = self.make_oms(rate_gate=gate_limit)
        coid = oms.submit(limit_req(100.0))
        await wait_until(lambda: oms.state(coid).is_terminal, message="place rejected by gate")
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.REJECTED)
        self.assertEqual(ex.count("place"), 0)
        self.assertEqual(ex.count("find"), 0)

        # 2. Place blocked by rate-gate deadline timeout -> REJECTED (NOT UNKNOWN)
        gate_to = _BlockingGate(asyncio.TimeoutError("deadline elapsed"))
        oms2, ex2, _ = self.make_oms(rate_gate=gate_to)
        coid2 = oms2.submit(limit_req(100.0))
        await wait_until(lambda: oms2.state(coid2).is_terminal, message="place deadline rejected")
        self.assertEqual(oms2.state(coid2).acked_status, OrderStatus.REJECTED)
        self.assertEqual(ex2.count("place"), 0)
        self.assertEqual(ex2.count("find"), 0)

        # 3. Replace blocked by SchwabSubmissionLimitError -> definitive freeze (no retry loop)
        class _RejectReplaceGate:
            def __init__(self) -> None:
                self.replace_calls = 0

            async def acquire(self, **kwargs):
                if str(kwargs.get("label", "")).startswith("replace:"):
                    self.replace_calls += 1
                    raise SchwabSubmissionLimitError("hard limit")

        gate3 = _RejectReplaceGate()
        oms3, ex3, _ = self.make_oms(rate_gate=gate3)
        coid3 = oms3.submit(limit_req(100.0))
        await wait_until(lambda: oms3.state(coid3).broker_order_id == "B1", message="place ack")
        oms3.replace_price(coid3, limit_price=99.0)
        await wait_until(
            lambda: oms3.state(coid3).failed_desired_version == oms3.state(coid3).desired_version,
            message="replace frozen on gate limit",
        )
        await asyncio.sleep(0.1)
        self.assertEqual(gate3.replace_calls, 1)
        self.assertEqual(ex3.count("replace"), 0)

    async def test_empty_order_id_on_place_triggers_ambiguous_reconciliation(self) -> None:
        oms, ex, _ = self.make_oms()
        ex.place_script.append(upd("", OrderStatus.ACCEPTED))
        ex.find_script.append(upd("B88", OrderStatus.WORKING))

        coid = oms.submit(limit_req(100.0))
        await wait_until(lambda: oms.state(coid).broker_order_id == "B88", message="empty order_id reconciled")
        self.assertEqual(oms.state(coid).acked_status, OrderStatus.WORKING)
        self.assertGreaterEqual(ex.count("find"), 1)

    async def test_order_manager_persists_ingested_updates_to_sqlite_store(self) -> None:
        from trade_engine.data.store import SQLiteStore

        store = SQLiteStore(":memory:")
        store.connect()
        try:
            oms, _, _ = self.make_oms(store=store)
            coid = oms.submit(limit_req(100.0))
            await wait_until(lambda: oms.state(coid).broker_order_id == "B1", message="place ack")
            oms.ingest_order_update(upd("B1", OrderStatus.FILLED, filled=100, avg=100.05))
            await wait_until(lambda: oms.state(coid).is_terminal, message="filled terminal")

            rows = store._conn.execute(
                "SELECT order_id, status, filled_quantity, avg_fill_price FROM order_updates ORDER BY id"
            ).fetchall()
            self.assertGreaterEqual(len(rows), 2)
            self.assertEqual(rows[-1], ("B1", "FILLED", 100.0, 100.05))
        finally:
            store.close()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
