"""Reconnect watchdogs on IBKRDepthFeed.

Socket loss (internet drop, mobile-login steal with socket close) fires
ib_insync's disconnectedEvent — the reconnect watchdog. A half-dead session
(farm outage / steal WITHOUT socket close) leaves the
socket ESTABLISHED while every book goes silent — the data-silence watchdog
forces the disconnect so the same reconnect path runs. These tests drive
both with stubbed connect/_resubscribe so no Gateway is needed.

Run: python -m unittest tests.test_ibkr_reconnect -v
"""
from __future__ import annotations

import asyncio
import unittest
from datetime import timedelta, timezone
from types import SimpleNamespace

from trade_engine.data.ibkr_market_data import IBKRDepthFeed
from trade_engine.data.order_book import OrderBook
from trade_engine.models import utc_now


class TestReconnectWatchdog(unittest.IsolatedAsyncioTestCase):
    def _feed(self) -> IBKRDepthFeed:
        feed = IBKRDepthFeed(host="127.0.0.1", port=0, client_id=99)
        feed._reconnect_delays = (0.01,)          # fast backoff for tests
        return feed

    async def test_reconnects_after_failures_then_resubscribes(self):
        feed = self._feed()
        feed._want_connected = True
        calls = {"connect": 0, "resub": 0}

        async def fake_connect():
            calls["connect"] += 1
            if calls["connect"] < 3:
                raise ConnectionRefusedError("gateway not back yet")

        async def fake_resubscribe():
            calls["resub"] += 1

        feed.connect = fake_connect
        feed._resubscribe = fake_resubscribe

        feed._on_disconnected()
        self.assertIsNotNone(feed._reconnect_task)
        await asyncio.wait_for(feed._reconnect_task, timeout=2.0)
        self.assertEqual(calls["connect"], 3)     # two failures + one success
        self.assertEqual(calls["resub"], 1)

    async def test_intentional_disconnect_does_not_reconnect(self):
        feed = self._feed()
        feed._want_connected = False              # disconnect() was called
        feed._on_disconnected()
        self.assertIsNone(feed._reconnect_task)

    async def test_duplicate_disconnect_events_spawn_one_task(self):
        feed = self._feed()
        feed._want_connected = True

        async def fake_connect():
            pass

        async def fake_resubscribe():
            pass

        feed.connect = fake_connect
        feed._resubscribe = fake_resubscribe
        feed._on_disconnected()
        task1 = feed._reconnect_task
        feed._on_disconnected()                   # event fired twice
        self.assertIs(feed._reconnect_task, task1)
        await asyncio.wait_for(task1, timeout=2.0)

    async def test_resubscribe_clears_state_and_uses_stored_instruments(self):
        feed = self._feed()
        from trade_engine.models import Instrument
        inst = Instrument.equity("AAPL")
        feed._instruments["AAPL"] = inst
        feed._tickers["AAPL"] = object()
        feed._trade_contracts["AAPL"] = object()
        feed._req_id_to_symbol[7] = "AAPL"
        book = feed.books["AAPL"] = OrderBook("AAPL")
        book.replace(bids=[], asks=[])

        seen = []

        async def fake_subscribe(instruments):
            seen.extend(instruments)

        feed.subscribe = fake_subscribe
        await feed._resubscribe()
        self.assertEqual(seen, [inst])            # resubscribes what we tracked
        self.assertEqual(feed._tickers, {})       # bookkeeping reset
        self.assertEqual(feed._trade_contracts, {})
        self.assertEqual(feed._req_id_to_symbol, {})
        self.assertEqual(feed.books["AAPL"].bids, [])   # stale ladder dropped

    async def test_stop_while_waiting_aborts_cleanly(self):
        feed = self._feed()
        feed._want_connected = True
        feed._reconnect_delays = (5.0,)           # long wait we will interrupt

        async def fake_connect():
            self.fail("must not connect after disconnect()")

        feed.connect = fake_connect
        feed._on_disconnected()
        task = feed._reconnect_task
        await asyncio.sleep(0.05)
        feed._want_connected = False              # what disconnect() sets
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task


class _FakeConnectedIB:
    """Socket looks alive; disconnect() records the force and fires the event
    like ib_insync does."""

    def __init__(self, feed: IBKRDepthFeed, forced: asyncio.Event) -> None:
        self._feed = feed
        self._forced = forced
        self._connected = True

    def isConnected(self) -> bool:
        return self._connected

    def disconnect(self) -> None:
        self._connected = False
        self._forced.set()
        self._feed._on_disconnected()


class TestSilenceWatchdog(unittest.IsolatedAsyncioTestCase):
    def _feed(self, *, threshold: float = 0.05) -> tuple[IBKRDepthFeed, asyncio.Event]:
        feed = IBKRDepthFeed(host="127.0.0.1", port=0, client_id=99,
                             data_silence_reconnect_seconds=threshold)
        feed._reconnect_delays = (0.01,)
        feed._want_connected = True
        feed._running = True
        feed._instruments["AAPL"] = object()
        feed._in_silence_window = lambda now: True        # pin: liquid hours
        forced = asyncio.Event()
        feed.ib = _FakeConnectedIB(feed, forced)
        return feed, forced

    async def test_liquid_hours_silence_forces_reconnect(self):
        feed, forced = self._feed()
        feed._silence_baseline = utc_now() - timedelta(seconds=60)

        calls = {"connect": 0, "resub": 0}

        async def fake_connect():
            calls["connect"] += 1
            feed._silence_baseline = utc_now()

        async def fake_resubscribe():
            calls["resub"] += 1

        feed.connect = fake_connect
        feed._resubscribe = fake_resubscribe
        feed._start_silence_watchdog()
        try:
            await asyncio.wait_for(forced.wait(), timeout=2.0)
            self.assertIsNotNone(feed._reconnect_task)
            await asyncio.wait_for(feed._reconnect_task, timeout=2.0)
            self.assertEqual(calls, {"connect": 1, "resub": 1})
        finally:
            feed._silence_task.cancel()

    async def test_fresh_book_updates_keep_watchdog_quiet(self):
        feed, forced = self._feed()
        feed._silence_baseline = utc_now() - timedelta(seconds=60)
        feed.last_update_utc["AAPL"] = utc_now() + timedelta(seconds=5)  # stays fresh
        feed._start_silence_watchdog()
        try:
            await asyncio.sleep(0.3)
            self.assertFalse(forced.is_set())
        finally:
            feed._silence_task.cancel()

    async def test_outside_liquid_hours_never_forces(self):
        feed, forced = self._feed()
        feed._in_silence_window = lambda now: False
        feed._silence_baseline = utc_now() - timedelta(seconds=3600)
        feed._start_silence_watchdog()
        try:
            await asyncio.sleep(0.3)
            self.assertFalse(forced.is_set())
        finally:
            feed._silence_task.cancel()

    async def test_zero_threshold_disables_watchdog(self):
        feed, _ = self._feed(threshold=0.0)
        feed._start_silence_watchdog()
        self.assertIsNone(feed._silence_task)


class TestTradeSilenceWatchdog(unittest.IsolatedAsyncioTestCase):
    """Books alive + no prints = dead tick-by-tick subs (can happen right
    after a restart: books update while CVD and the recorder starve)."""

    def _feed(self, *, trade_threshold: float = 0.05) -> tuple[IBKRDepthFeed, asyncio.Event]:
        feed = IBKRDepthFeed(host="127.0.0.1", port=0, client_id=99,
                             data_silence_reconnect_seconds=60.0,
                             trade_silence_reconnect_seconds=trade_threshold)
        feed._reconnect_delays = (0.01,)
        feed._want_connected = True
        feed._running = True
        feed._instruments["AAPL"] = object()
        feed._trade_contracts["AAPL"] = object()
        feed._in_silence_window = lambda now: True
        # Books stay fresh for the whole test: never trip the book check.
        feed.last_update_utc["AAPL"] = utc_now() + timedelta(seconds=60)
        forced = asyncio.Event()
        feed.ib = _FakeConnectedIB(feed, forced)
        return feed, forced

    async def test_books_alive_but_no_prints_forces_reconnect(self):
        feed, forced = self._feed()
        feed._silence_baseline = utc_now() - timedelta(seconds=60)

        async def fake_connect():
            feed._silence_baseline = utc_now()

        async def fake_resubscribe():
            pass

        feed.connect = fake_connect
        feed._resubscribe = fake_resubscribe
        # The watchdog tick is derived from the BOOK threshold (60s here), so
        # tighten it for the test instead of waiting 20s.
        feed.data_silence_reconnect_seconds = 0.06
        feed._start_silence_watchdog()
        try:
            await asyncio.wait_for(forced.wait(), timeout=2.0)
            self.assertEqual(feed._trade_force_count, 1)
            await asyncio.wait_for(feed._reconnect_task, timeout=2.0)
        finally:
            feed._want_connected = False          # stop any follow-up cycle
            feed._silence_task.cancel()
            if feed._reconnect_task is not None:
                feed._reconnect_task.cancel()

    async def test_fresh_prints_keep_watchdog_quiet(self):
        feed, forced = self._feed()
        feed._silence_baseline = utc_now() - timedelta(seconds=60)
        feed.data_silence_reconnect_seconds = 0.06
        feed.last_trade_utc = utc_now() + timedelta(seconds=60)   # prints flowing
        feed._start_silence_watchdog()
        try:
            await asyncio.sleep(0.3)
            self.assertFalse(forced.is_set())
        finally:
            feed._silence_task.cancel()

    async def test_no_trade_subscriptions_never_forces(self):
        feed, forced = self._feed()
        feed._trade_contracts.clear()             # e.g. subscribe_trades=False
        feed._silence_baseline = utc_now() - timedelta(seconds=3600)
        feed.data_silence_reconnect_seconds = 0.06
        feed._start_silence_watchdog()
        try:
            await asyncio.sleep(0.3)
            self.assertFalse(forced.is_set())
        finally:
            feed._silence_task.cancel()


class _FakeResubIB(_FakeConnectedIB):
    """Adds tick-by-tick call recording for the per-symbol resubscribe path."""

    def __init__(self, feed: IBKRDepthFeed, forced: asyncio.Event) -> None:
        super().__init__(feed, forced)
        self.cancelled: list[tuple[object, str]] = []
        self.requested: list[tuple[object, str]] = []

    def cancelTickByTickData(self, contract, tick_type) -> None:
        self.cancelled.append((contract, tick_type))

    def reqTickByTickData(self, contract, tick_type, number_of_ticks, ignore_size):
        self.requested.append((contract, tick_type))


class TestPerSymbolTradeWatchdog(unittest.IsolatedAsyncioTestCase):
    """One symbol's tick-by-tick sub can die while others keep printing, and
    a feed-wide freshness timestamp is blind to that. Partial staleness must
    resubscribe just the dead symbol; only all-dead drops the socket."""

    def _feed(self) -> tuple[IBKRDepthFeed, asyncio.Event, _FakeResubIB]:
        feed = IBKRDepthFeed(host="127.0.0.1", port=0, client_id=99,
                             data_silence_reconnect_seconds=60.0,
                             trade_silence_reconnect_seconds=0.05)
        feed._reconnect_delays = (0.01,)
        feed._want_connected = True
        feed._running = True
        feed._in_silence_window = lambda now: True
        for sym in ("AAPL", "MSFT"):
            feed._instruments[sym] = object()
            feed._trade_contracts[sym] = SimpleNamespace(symbol=sym, kind="trade")
            feed._quote_contracts[sym] = SimpleNamespace(symbol=sym, kind="quote")
            # Books stay fresh: never trip the book check.
            feed.last_update_utc[sym] = utc_now() + timedelta(seconds=60)
        forced = asyncio.Event()
        ib = _FakeResubIB(feed, forced)
        feed.ib = ib
        feed.data_silence_reconnect_seconds = 0.06    # tight watchdog tick
        return feed, forced, ib

    async def test_one_dead_symbol_resubscribes_only_that_symbol(self):
        feed, forced, ib = self._feed()
        feed._silence_baseline = utc_now() - timedelta(seconds=60)
        # AAPL prints keep flowing; MSFT has printed nothing since baseline.
        feed.last_trade_utc = utc_now() + timedelta(seconds=60)
        feed.last_trade_utc_by_symbol["AAPL"] = utc_now() + timedelta(seconds=60)
        feed._start_silence_watchdog()
        try:
            for _ in range(100):
                await asyncio.sleep(0.03)
                if ib.requested:
                    break
            symbols = {c.symbol for c, _ in ib.requested}
            self.assertEqual(symbols, {"MSFT"})
            kinds = {t for _, t in ib.requested}
            self.assertEqual(kinds, {"AllLast", "BidAsk"})   # both streams renewed
            self.assertEqual({c.symbol for c, _ in ib.cancelled}, {"MSFT"})
            self.assertFalse(forced.is_set())                # socket untouched
            self.assertEqual(feed._trade_resub_count.get("MSFT"), 1)
        finally:
            feed._silence_task.cancel()

    async def test_resubscribed_symbol_gets_full_escalated_threshold(self):
        # Deterministic check on the staleness rule itself (no watchdog races):
        # after a resubscribe the symbol's clock restarts at the resub baseline
        # and the threshold doubles, so it must NOT re-trip inside one base
        # threshold and MUST trip once the escalated threshold has elapsed.
        feed, forced, ib = self._feed()
        feed.trade_silence_reconnect_seconds = 10.0
        feed._silence_baseline = utc_now() - timedelta(seconds=3600)
        feed.last_trade_utc_by_symbol["AAPL"] = utc_now()
        feed._trade_resub_count["MSFT"] = 1                # one attempt made
        feed._trade_resub_baseline["MSFT"] = utc_now() - timedelta(seconds=15)
        # 15s elapsed < 20s escalated threshold: not stale yet.
        self.assertEqual(feed._stale_trade_symbols(utc_now()), [])
        feed._trade_resub_baseline["MSFT"] = utc_now() - timedelta(seconds=25)
        self.assertEqual(feed._stale_trade_symbols(utc_now()), ["MSFT"])

    async def test_all_dead_symbols_force_full_reconnect(self):
        feed, forced, ib = self._feed()
        feed._silence_baseline = utc_now() - timedelta(seconds=60)

        async def fake_connect():
            feed._silence_baseline = utc_now()

        async def fake_resubscribe():
            pass

        feed.connect = fake_connect
        feed._resubscribe = fake_resubscribe
        feed._start_silence_watchdog()
        try:
            await asyncio.wait_for(forced.wait(), timeout=2.0)
            self.assertEqual(feed._trade_force_count, 1)
            self.assertEqual(ib.requested, [])    # no surgical resub: full drop
            await asyncio.wait_for(feed._reconnect_task, timeout=2.0)
        finally:
            feed._want_connected = False
            feed._silence_task.cancel()
            if feed._reconnect_task is not None:
                feed._reconnect_task.cancel()

    async def test_print_arrival_clears_symbol_escalation(self):
        feed, forced, ib = self._feed()
        feed._trade_resub_count["MSFT"] = 2
        feed._trade_resub_baseline["MSFT"] = utc_now()
        ticker = SimpleNamespace(tickByTicks=[
            SimpleNamespace(price=100.0, size=5.0, time=utc_now(), exchange="NSDQ"),
        ])
        feed._publish_trade_prints(ticker, "MSFT")
        self.assertNotIn("MSFT", feed._trade_resub_count)
        self.assertNotIn("MSFT", feed._trade_resub_baseline)
        self.assertIn("MSFT", feed.last_trade_utc_by_symbol)


class _FakeHistIB:
    """Historical-bars stub: records requests, returns canned bars, and looks
    connected so the backfill task proceeds."""

    def __init__(self, bars: list) -> None:
        self.bars = bars
        self.calls: list[dict] = []

    def isConnected(self) -> bool:
        return True

    async def reqHistoricalDataAsync(self, contract, *, endDateTime, durationStr,
                                     barSizeSetting, whatToShow, useRTH, formatDate):
        self.calls.append({"end": endDateTime, "duration": durationStr,
                           "bar_size": barSizeSetting, "what": whatToShow,
                           "use_rth": useRTH})
        return self.bars


def _bar(ts, o=100.0, h=101.0, low=99.5, c=100.5, volume=12):
    return SimpleNamespace(date=ts, open=o, high=h, low=low, close=c, volume=volume)


class TestHistoricalBackfill(unittest.IsolatedAsyncioTestCase):
    """Prints resuming after a gap must fetch the gap as 5s TRADES bars and
    hand synthetic HIST prints to on_backfill_trades (tape continuity;
    live CVD stays real-print-only by wiring, not tested here)."""

    def _feed(self, bars: list, *, gap_threshold: float = 60.0):
        feed = IBKRDepthFeed(host="127.0.0.1", port=0, client_id=99,
                             backfill_after_gap_seconds=gap_threshold)
        feed._backfill_chunk_pause = 0.0
        # The session clamp uses wall-clock ET (weekday + 09:30 open); pin it
        # so the test is deterministic at any hour/day it runs.
        feed._clamp_gap_to_session = lambda prev, now: prev
        feed._trade_contracts["AAPL"] = SimpleNamespace(symbol="AAPL")
        feed.ib = _FakeHistIB(bars)
        received: list[tuple[str, list]] = []
        feed.on_backfill_trades = lambda sym, prints: received.append((sym, prints))
        return feed, received

    @staticmethod
    def _resume_print(feed: IBKRDepthFeed, symbol: str = "AAPL") -> None:
        ticker = SimpleNamespace(tickByTicks=[
            SimpleNamespace(price=100.7, size=3.0, time=utc_now(), exchange="NSDQ"),
        ])
        feed._publish_trade_prints(ticker, symbol)

    async def test_resume_after_gap_backfills_hist_prints(self):
        now = utc_now()
        in_gap = _bar(now - timedelta(seconds=150), volume=12)
        after_gap = _bar(now + timedelta(seconds=30))      # outside window
        feed, received = self._feed([in_gap, after_gap])
        feed.last_trade_utc_by_symbol["AAPL"] = now - timedelta(seconds=300)
        self._resume_print(feed)
        task = feed._backfill_tasks.get("AAPL")
        self.assertIsNotNone(task)
        await asyncio.wait_for(task, timeout=2.0)

        self.assertEqual(len(received), 1)
        symbol, prints = received[0]
        self.assertEqual(symbol, "AAPL")
        self.assertEqual(len(prints), 4)                   # O/H/L/C of one bar
        self.assertTrue(all(p.exchange == "HIST" for p in prints))
        self.assertEqual([p.price for p in prints], [100.0, 101.0, 99.5, 100.5])
        # Bar volume is in round lots; all of it rides the close print.
        self.assertEqual([p.size for p in prints], [0.0, 0.0, 0.0, 1200.0])
        self.assertEqual(prints, sorted(prints, key=lambda p: p.ts_utc))
        call = feed.ib.calls[0]
        self.assertEqual(call["bar_size"], "5 secs")
        self.assertEqual(call["what"], "TRADES")
        self.assertTrue(call["use_rth"])

    async def test_short_gap_or_first_print_does_not_backfill(self):
        feed, received = self._feed([_bar(utc_now())])
        self._resume_print(feed)                           # no anchor: first print
        self.assertNotIn("AAPL", feed._backfill_tasks)
        feed.last_trade_utc_by_symbol["AAPL"] = utc_now() - timedelta(seconds=10)
        self._resume_print(feed)                           # 10s < 60s threshold
        self.assertNotIn("AAPL", feed._backfill_tasks)
        self.assertEqual(received, [])

    async def test_long_gap_paginates_within_ibkr_bar_limits(self):
        now = utc_now()
        bars = [_bar(now - timedelta(seconds=100), volume=1),      # newest chunk
                _bar(now - timedelta(seconds=8000), volume=2)]     # oldest chunk
        feed, received = self._feed(bars)
        feed.last_trade_utc_by_symbol["AAPL"] = now - timedelta(seconds=10800)
        self._resume_print(feed)
        await asyncio.wait_for(feed._backfill_tasks["AAPL"], timeout=2.0)

        self.assertEqual(len(feed.ib.calls), 2)            # 3h gap -> 2h + 1h
        for call in feed.ib.calls:
            seconds = int(call["duration"].split()[0])
            self.assertLessEqual(seconds, 7200)            # per-request cap
        # Every returned bar is filtered to its own chunk window: the same
        # canned list came back twice, yet each bar lands exactly once.
        _, prints = received[0]
        self.assertEqual(len(prints), 8)
        self.assertEqual(sum(p.size for p in prints), (1 + 2) * 100.0)


class TestUpdateSubscriptionCleanup(unittest.IsolatedAsyncioTestCase):
    async def test_update_subscription_to_existing_symbol_cancels_old_symbol(self):
        feed = IBKRDepthFeed()
        canceled_depth: list = []
        canceled_tbt: list = []

        class _FakeIB:
            def isConnected(self):
                return True

            def cancelMktDepth(self, contract, smart_depth):
                canceled_depth.append((contract.symbol, smart_depth))

            def cancelTickByTickData(self, contract, tick_type):
                canceled_tbt.append((contract.symbol, tick_type))

        class _FakeEvent:
            def __isub__(self, fn):
                return self

        feed.ib = _FakeIB()
        aapl_contract = SimpleNamespace(symbol="AAPL")
        ibm_contract = SimpleNamespace(symbol="IBM")
        feed._tickers["AAPL"] = SimpleNamespace(contract=aapl_contract, updateEvent=_FakeEvent())
        feed._tickers["IBM"] = SimpleNamespace(contract=ibm_contract, updateEvent=_FakeEvent())
        feed._trade_contracts["AAPL"] = aapl_contract
        feed._quote_contracts["AAPL"] = aapl_contract
        feed._req_id_to_symbol[101] = "AAPL"
        pending_task = asyncio.create_task(asyncio.sleep(60))
        feed._backfill_tasks["AAPL"] = pending_task

        await feed.update_subscription("AAPL", "IBM")
        await asyncio.sleep(0)

        self.assertNotIn("AAPL", feed._tickers)
        self.assertIn("IBM", feed._tickers)
        self.assertEqual(canceled_depth, [("AAPL", feed.smart_depth)])
        self.assertEqual(canceled_tbt, [("AAPL", "AllLast"), ("AAPL", "BidAsk")])
        self.assertNotIn(101, feed._req_id_to_symbol)
        self.assertTrue(pending_task.cancelled())


if __name__ == "__main__":
    unittest.main()
