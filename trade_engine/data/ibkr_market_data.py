from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator, Callable
from zoneinfo import ZoneInfo

from trade_engine.data.order_book import OrderBook
from trade_engine.data.store import SQLiteStore
from trade_engine.models import AssetType, BookSnapshot, DepthLevel, Instrument, TradePrint, utc_now


class IBKRDepthFeed:
    """Live IBKR L2 feed with latest-book cache and bounded event queue."""

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 7497,
        client_id: int = 22,
        depth_rows: int = 20,
        smart_depth: bool = True,
        queue_size: int = 10_000,
        subscribe_trades: bool = True,
        subscribe_bidask: bool = True,
        trade_queue_size: int = 50_000,
        store: SQLiteStore | None = None,
        store_every_n: int = 10,
        data_silence_reconnect_seconds: float = 90.0,
        trade_silence_reconnect_seconds: float = 180.0,
        data_silence_window: tuple[str, str] = ("09:30", "16:00"),
        data_silence_timezone: str = "America/New_York",
        backfill_after_gap_seconds: float = 120.0,
        recovery_interval_seconds: float = 180.0,
        ibc_command_port: int = 0,
        ibc_host: str = "127.0.0.1",
        ibc_reconnect_after: int = 3,
    ) -> None:
        self.host = host
        self.port = port
        self.client_id = client_id
        self.depth_rows = depth_rows
        self.smart_depth = smart_depth
        self.subscribe_trades = subscribe_trades
        # Tick-by-tick NBBO alongside the prints: the L2 depth is conflated to
        # ~4-5 Hz, but BidAsk streams every quote change, so each TradePrint can
        # carry the exact bid/ask (+sizes) at execution for quote-accurate CVD
        # classification. One extra market-data subscription per symbol.
        self.subscribe_bidask = subscribe_bidask
        self.store = store
        self.store_every_n = max(1, store_every_n)
        self.ib: Any | None = None
        self.books: dict[str, OrderBook] = {}
        self.last_update_utc: dict[str, datetime] = {}
        self._queue: asyncio.Queue[BookSnapshot] = asyncio.Queue(maxsize=queue_size)
        self._trade_queue: asyncio.Queue[TradePrint] = asyncio.Queue(maxsize=trade_queue_size)
        self._tickers: dict[str, Any] = {}
        self._trade_contracts: dict[str, Any] = {}
        self._quote_contracts: dict[str, Any] = {}
        self._nbbo: dict[str, tuple[float, float, float, float]] = {}  # bid, ask, bid_sz, ask_sz
        self._req_id_to_symbol: dict[int, str] = {}
        self._instruments: dict[str, Instrument] = {}   # for resubscribe after reconnect
        self._snapshot_count = 0
        self._running = False
        self._want_connected = False
        self._reconnect_task: asyncio.Task | None = None
        # Reconnect backoff schedule (seconds); last value repeats. Overridable
        # for tests. Socket loss happens in practice from internet drops and
        # from an IBKR mobile login stealing the data session.
        self._reconnect_delays: tuple[float, ...] = (1.0, 2.0, 5.0, 10.0, 30.0, 60.0)
        # Data-silence watchdogs (see _silence_watchdog_loop): 0 disables each.
        self.data_silence_reconnect_seconds = data_silence_reconnect_seconds
        self.trade_silence_reconnect_seconds = trade_silence_reconnect_seconds
        sh, sm = (int(x) for x in data_silence_window[0].split(":"))
        eh, em = (int(x) for x in data_silence_window[1].split(":"))
        self._silence_window = (sh * 60 + sm, eh * 60 + em)
        self._silence_tz = ZoneInfo(data_silence_timezone)
        self._silence_task: asyncio.Task | None = None
        self._silence_baseline = utc_now()
        self.last_trade_utc: datetime | None = None
        # Per-symbol print freshness: all prints can die together, but one
        # symbol's tick-by-tick subscription can also die alone, which a
        # feed-wide timestamp cannot see. Per-symbol tracking also anchors the
        # historical catch-up.
        self.last_trade_utc_by_symbol: dict[str, datetime] = {}
        self._trade_force_count = 0
        self._trade_resub_count: dict[str, int] = {}       # per-symbol escalation
        self._trade_resub_baseline: dict[str, datetime] = {}
        self._book_force_count = 0
        # Historical catch-up after a print outage: when a symbol's prints
        # resume after >= backfill_after_gap_seconds of silence, fetch 5s
        # TRADES bars for the gap and hand synthetic prints (exchange="HIST")
        # to on_backfill_trades. 0 or a None callback disables. Wire the
        # callback to the TickRecorder so the recorded tape stays continuous;
        # live CVD should stay real-print-only.
        self.backfill_after_gap_seconds = backfill_after_gap_seconds
        self.on_backfill_trades: Callable[[str, list[TradePrint]], None] | None = None
        self._backfill_tasks: dict[str, asyncio.Task] = {}
        self.ib_errors: dict[int, int] = {}                 # diagnostic IB error counts (see _DIAG_CODES)
        self._diag_last: dict[tuple[int, str], datetime] = {}
        # Session recovery: a login to the same IBKR user elsewhere (mobile app,
        # TWS) takes the market data away. Forced recoveries are at most
        # `recovery_interval_seconds` apart for the whole session (0 = uncapped
        # escalation). Optional IBC hook: every `ibc_reconnect_after` fruitless
        # recoveries, ask IBC's command server to RECONNECTDATA (TWS Ctrl+Alt+F),
        # which re-establishes the Gateway's own data-farm connections.
        self.recovery_interval_seconds = recovery_interval_seconds
        self.ibc_command_port = int(ibc_command_port or 0)
        self.ibc_host = ibc_host
        self.ibc_reconnect_after = max(1, int(ibc_reconnect_after))
        self.competing_session_since: datetime | None = None
        self._backfill_chunk_pause = 2.0    # seconds between historical requests

    async def connect(self) -> None:
        try:
            from ib_insync import IB
        except ImportError as exc:
            raise RuntimeError("ib_insync is required for IBKR market depth. Install requirements.txt.") from exc
        self.ib = IB()
        await self.ib.connectAsync(self.host, self.port, clientId=self.client_id)
        self.ib.errorEvent += self._on_error
        self.ib.disconnectedEvent += self._on_disconnected
        self._want_connected = True
        # Every fresh connection gets a full silence threshold to produce data
        # before the silence watchdog may declare it dead.
        self._silence_baseline = utc_now()

    # ------------------------------------------------------------------
    # Reconnect watchdog
    # ------------------------------------------------------------------

    def _on_disconnected(self) -> None:
        """ib_insync fires this on socket loss (Gateway restart, net drop,
        mobile-login session steal). Intentional disconnects don't reconnect."""
        if not self._want_connected:
            return
        if self._reconnect_task is not None and not self._reconnect_task.done():
            return
        print("[IBKRDepthFeed] connection lost - reconnect watchdog engaged")
        self._reconnect_task = asyncio.create_task(
            self._reconnect_loop(), name="ibkr-reconnect")

    async def _reconnect_loop(self) -> None:
        attempt = 0
        while self._want_connected:
            delay = self._reconnect_delays[min(attempt, len(self._reconnect_delays) - 1)]
            await asyncio.sleep(delay)
            if not self._want_connected:
                return
            attempt += 1
            try:
                await self.connect()
                await self._resubscribe()
                print(f"[IBKRDepthFeed] reconnected after {attempt} attempt(s); "
                      f"resubscribed {len(self._instruments)} symbols. "
                      "Live CVD misses the outage; the recorded tape is "
                      "backfilled from historical bars once prints resume.")
                return
            except Exception as exc:
                print(f"[IBKRDepthFeed] reconnect attempt {attempt} failed: {exc}")
                # If connect succeeded but resubscribe failed, drop the half-open
                # socket - a second connect with the same client id would be
                # rejected as a duplicate and the loop could never recover.
                try:
                    if self.ib is not None and self.ib.isConnected():
                        self.ib.disconnect()
                except Exception:
                    pass

    # ------------------------------------------------------------------
    # Data-silence watchdog
    # ------------------------------------------------------------------

    def _start_silence_watchdog(self) -> None:
        if self.data_silence_reconnect_seconds <= 0:
            return
        if self._silence_task is not None and not self._silence_task.done():
            return
        self._silence_task = asyncio.create_task(
            self._silence_watchdog_loop(), name="ibkr-silence-watchdog")

    def _in_silence_window(self, now_utc: datetime) -> bool:
        et = now_utc.astimezone(self._silence_tz)
        if et.weekday() >= 5:
            return False
        lo, hi = self._silence_window
        minute = et.hour * 60 + et.minute
        return lo <= minute < hi

    def _note_data_back(self, what: str) -> None:
        if self.competing_session_since is not None:
            mins = (utc_now() - self.competing_session_since).total_seconds() / 60.0
            print(f"[IBKRDepthFeed] market data is back ({what}) after {mins:.0f} min of a competing login")
            self.competing_session_since = None

    def _cancel_all_subscriptions(self) -> int:
        """Best-effort explicit cancel of every depth and tick-by-tick subscription
        on the live connection. A dropped socket may leave them counted against
        IBKR's tick-by-tick cap inside the Gateway, so the fresh subscriptions
        after the reconnect get rejected (prints stay dead, books return)."""
        ib, n = self.ib, 0
        if ib is None:
            return 0
        for ticker in list(self._tickers.values()):
            try:
                ib.cancelMktDepth(ticker.contract, isSmartDepth=self.smart_depth)
                n += 1
            except Exception:
                pass
        for contracts, tick_type in ((self._trade_contracts, "AllLast"), (self._quote_contracts, "BidAsk")):
            for contract in list(contracts.values()):
                try:
                    ib.cancelTickByTickData(contract, tick_type)
                    n += 1
                except Exception:
                    pass
        return n

    def _ibc_command(self, command: str) -> str | None:
        """Send one command to IBC's command server (if configured) and return its reply."""
        if not self.ibc_command_port:
            return None
        import socket
        try:
            with socket.create_connection((self.ibc_host, self.ibc_command_port), timeout=3.0) as s:
                s.sendall((command + "\n").encode("ascii"))
                s.settimeout(3.0)
                try:
                    reply = s.recv(512).decode("ascii", "replace").strip()
                except Exception:
                    reply = ""
            print(f"[IBKRDepthFeed] IBC {command}: {reply or 'sent'}")
            return reply
        except Exception as exc:
            print(f"[IBKRDepthFeed] IBC {command} failed: {exc!r}")
            return None

    def _maybe_ibc_reconnect(self, attempts: int, what: str) -> None:
        if self.ibc_command_port and attempts > 0 and attempts % self.ibc_reconnect_after == 0:
            print(f"[IBKRDepthFeed] {attempts} recoveries have not restored {what} - asking IB Gateway "
                  "(via IBC) to reconnect its market-data farms")
            self._ibc_command("RECONNECTDATA")

    def _force_reconnect(self, reason: str) -> None:
        print(f"[IBKRDepthFeed] {reason}")
        self._silence_baseline = utc_now()        # full threshold before re-forcing
        try:
            if self.ib is not None and self.ib.isConnected():
                self._cancel_all_subscriptions()   # free Gateway-side subscription counts
                self.ib.disconnect()               # fires disconnectedEvent -> watchdog
            else:
                self._on_disconnected()            # socket already gone, event unseen
        except Exception as exc:
            print(f"[IBKRDepthFeed] forced reconnect failed: {exc}")

    async def _silence_watchdog_loop(self) -> None:
        """The disconnect watchdog above only sees SOCKET loss. Two half-dead
        shapes need their own detection:

        1. Whole session dead: an IBKR farm outage or session steal leaves the
           socket ESTABLISHED while every subscription goes silent. No
           disconnectedEvent fires and the books stay stale forever.
        2. Trades dead, books alive: tick-by-tick subscriptions get rejected
           at subscribe time (e.g. right after a process restart the gateway
           still counts the killed process's subs against the tick-by-tick
           cap) or die later. Prints feed CVD and the recorder, so this half
           matters just as much.

        During liquid hours, silence across ALL subscribed books (conflated L2
        ticking several times a second) or ALL trade streams (liquid names
        print many times a second) is unambiguous: force-drop the socket and let the
        normal reconnect+resubscribe path take over. Trade silence is judged
        PER SYMBOL: when only some symbols stopped printing the session is
        clearly alive, so those symbols get a surgical tick-by-tick
        resubscribe instead of a socket drop. Both paths escalate their
        thresholds per attempt so a permanent entitlement problem degrades to
        occasional retries instead of a reconnect storm."""
        threshold = self.data_silence_reconnect_seconds
        tick = min(10.0, max(threshold / 3.0, 0.01))
        try:
            while True:
                await asyncio.sleep(tick)
                if not self._want_connected or not self._running or not self._instruments:
                    continue
                if self._reconnect_task is not None and not self._reconnect_task.done():
                    continue                      # reconnect already in flight
                now = utc_now()
                if not self._in_silence_window(now):
                    continue
                newest = max(self.last_update_utc.values(), default=None)
                if newest is None or newest < self._silence_baseline:
                    newest = self._silence_baseline
                silent_for = (now - newest).total_seconds()
                if threshold > 0 and silent_for >= threshold:
                    self._book_force_count += 1
                    self._maybe_ibc_reconnect(self._book_force_count, "book updates")
                    self._force_reconnect(
                        f"no book updates on any of {len(self._instruments)} "
                        f"subscribed symbols for {silent_for:.0f}s during liquid "
                        "hours - socket is up but the data session is dead; "
                        f"forcing reconnect (#{self._book_force_count}).")
                    self._print_gateway_guidance(self._book_force_count, "book updates")
                    continue
                # Books alive — now check the trade streams, per symbol.
                if self.trade_silence_reconnect_seconds <= 0:
                    continue
                if not (self.subscribe_trades and self._trade_contracts):
                    continue
                stale = self._stale_trade_symbols(now)
                if not stale:
                    continue
                if len(stale) == len(self._trade_contracts):
                    # Every trade stream is dead together:
                    # feed-wide escalation, drop the socket, resubscribe all.
                    t_threshold = self._escalated(self.trade_silence_reconnect_seconds,
                                                  self._trade_force_count)
                    newest_trade = self.last_trade_utc or self._silence_baseline
                    if newest_trade < self._silence_baseline:
                        newest_trade = self._silence_baseline
                    t_silent = (now - newest_trade).total_seconds()
                    if t_silent < t_threshold:
                        continue
                    self._trade_force_count += 1
                    self._maybe_ibc_reconnect(self._trade_force_count, "trade prints")
                    self._force_reconnect(
                        f"books are updating but no trade print on any of "
                        f"{len(self._trade_contracts)} symbols for {t_silent:.0f}s "
                        "during liquid hours - tick-by-tick subscriptions are dead; "
                        f"forcing reconnect (#{self._trade_force_count}).")
                    self._print_gateway_guidance(self._trade_force_count, "trade prints")
                    continue
                # Some symbols still print, so the socket and data session are
                # fine — only individual tick-by-tick subs died (rejected at
                # subscribe time or dropped later). Cancel + re-request just
                # those; depth and the healthy symbols stay untouched.
                for sym in stale:
                    count = self._trade_resub_count.get(sym, 0) + 1
                    self._trade_resub_count[sym] = count
                    self._trade_resub_baseline[sym] = now
                    newest = self.last_trade_utc_by_symbol.get(sym) or self._silence_baseline
                    print(f"[IBKRDepthFeed] books are updating but no {sym} trade "
                          f"print for {(now - newest).total_seconds():.0f}s while "
                          f"other symbols print - resubscribing {sym} tick-by-tick "
                          f"(#{count}).")
                    self._resubscribe_symbol_ticks(sym)
                    self._maybe_ibc_reconnect(count, f"{sym} trade prints")
                    self._print_gateway_guidance(count, f"{sym} trade prints")
        except asyncio.CancelledError:
            return

    @staticmethod
    def _print_gateway_guidance(force_count: int, what: str) -> None:
        """API-level reconnects can only heal API-level wedges. After a farm
        break, depth can resume server-side while tick-by-tick stays dead
        until IB Gateway itself restarts. When repeated forces buy nothing,
        say so loudly, because the fix at that point is outside this process."""
        if force_count != 3:
            return
        print("=" * 70)
        print(f"[IBKRDepthFeed] {force_count} forced reconnects have NOT restored "
              f"{what}. The wedge is likely inside IB Gateway's own IBKR session "
              "- engine restarts will not clear it. Retries continue every few minutes; "
              "if they keep failing, RESTART IB GATEWAY (or run it under IBC with the "
              "command server so the engine can request RECONNECTDATA itself).")
        print("=" * 70)

    def _escalated(self, base: float, count: int) -> float:
        """Retry threshold after `count` fruitless attempts: grows with each try,
        but never beyond the recovery interval, so a dead stream is retried every
        few minutes for the rest of the session instead of every 30."""
        t = base * (1 + min(count, 9))
        if self.recovery_interval_seconds > 0:
            t = min(t, max(base, self.recovery_interval_seconds))
        return t

    def _stale_trade_symbols(self, now: datetime) -> list[str]:
        """Trade-subscribed symbols whose print silence exceeds their per-symbol
        escalated threshold. Baselines: the connection baseline plus the
        symbol's own last resubscribe, so every recovery attempt gets a full
        threshold to prove itself before the next escalation."""
        stale: list[str] = []
        for sym in self._trade_contracts:
            threshold = self._escalated(self.trade_silence_reconnect_seconds,
                                        self._trade_resub_count.get(sym, 0))
            newest = self.last_trade_utc_by_symbol.get(sym) or self._silence_baseline
            if newest < self._silence_baseline:
                newest = self._silence_baseline
            resub_baseline = self._trade_resub_baseline.get(sym)
            if resub_baseline is not None and resub_baseline > newest:
                newest = resub_baseline
            if (now - newest).total_seconds() >= threshold:
                stale.append(sym)
        return stale

    def _resubscribe_symbol_ticks(self, symbol: str) -> None:
        """Cancel + re-request one symbol's tick-by-tick streams on the live
        connection. Depth (and every other symbol) is left alone: this is the
        surgical fix for a single dead AllLast/BidAsk sub, where dropping the
        whole socket would cost a book gap on healthy symbols too."""
        ib = self.ib
        if ib is None or not ib.isConnected():
            return
        contract = self._trade_contracts.get(symbol)
        if contract is not None:
            try:
                ib.cancelTickByTickData(contract, "AllLast")
            except Exception:
                pass
            try:
                ib.reqTickByTickData(contract, "AllLast", 0, False)
            except Exception as exc:
                print(f"[IBKRDepthFeed] {symbol} AllLast resubscribe failed: {exc}")
        quote_contract = self._quote_contracts.get(symbol)
        if quote_contract is not None:
            try:
                ib.cancelTickByTickData(quote_contract, "BidAsk")
            except Exception:
                pass
            try:
                ib.reqTickByTickData(quote_contract, "BidAsk", 0, False)
            except Exception as exc:
                print(f"[IBKRDepthFeed] {symbol} BidAsk resubscribe failed: {exc}")

    async def _resubscribe(self) -> None:
        """Drop all subscription bookkeeping and stale ladders, then subscribe
        the same instruments on the fresh connection."""
        instruments = list(self._instruments.values())
        self._tickers.clear()
        self._trade_contracts.clear()
        self._quote_contracts.clear()
        self._nbbo.clear()
        self._req_id_to_symbol.clear()
        for book in self.books.values():
            book.clear()
        await self.subscribe(instruments)

    async def disconnect(self) -> None:
        self._want_connected = False
        if self._reconnect_task is not None:
            self._reconnect_task.cancel()
            self._reconnect_task = None
        if self._silence_task is not None:
            self._silence_task.cancel()
            self._silence_task = None
        for task in self._backfill_tasks.values():
            if not task.done():
                task.cancel()
        self._backfill_tasks.clear()
        if self.ib is None:
            return
        for ticker in list(self._tickers.values()):
            try:
                self.ib.cancelMktDepth(ticker.contract, self.smart_depth)
            except Exception:
                pass
        for contract in list(self._trade_contracts.values()):
            try:
                self.ib.cancelTickByTickData(contract, "AllLast")
            except Exception:
                pass
        for contract in list(self._quote_contracts.values()):
            try:
                self.ib.cancelTickByTickData(contract, "BidAsk")
            except Exception:
                pass
        self._tickers.clear()
        self._trade_contracts.clear()
        self._quote_contracts.clear()
        self._nbbo.clear()
        self._req_id_to_symbol.clear()
        if self.ib.isConnected():
            self.ib.disconnect()
        self._running = False

    async def subscribe(self, instruments: list[Instrument | str]) -> None:
        ib = self._require_ib()
        for item in instruments:
            instrument = Instrument.equity(item) if isinstance(item, str) else item
            contract = self._to_contract(instrument)
            qualified = await ib.qualifyContractsAsync(contract)
            if not qualified:
                raise ValueError(f"IBKR could not qualify market-depth contract: {instrument}")
            contract = qualified[0]
            symbol = instrument.symbol.upper()
            if symbol in self._tickers:
                continue
            self._instruments[symbol] = instrument
            self.books[symbol] = OrderBook(symbol)
            ticker = ib.reqMktDepth(contract, numRows=self.depth_rows, isSmartDepth=self.smart_depth)
            ticker.updateEvent += self._on_ticker_update
            self._tickers[symbol] = ticker
            ticker_id = getattr(ticker, "tickerId", None)
            if ticker_id is not None:
                self._req_id_to_symbol[int(ticker_id)] = symbol
            if self.subscribe_trades and instrument.asset_type == AssetType.EQUITY:
                ib.reqTickByTickData(contract, "AllLast", 0, False)
                self._trade_contracts[symbol] = contract
            if self.subscribe_bidask and instrument.asset_type == AssetType.EQUITY:
                ib.reqTickByTickData(contract, "BidAsk", 0, False)
                self._quote_contracts[symbol] = contract
            await asyncio.sleep(0.05)
        self._running = True

    def _cancel_symbol_subscription(self, symbol: str) -> None:
        """Cancel active IBKR depth/tick subscriptions and clear local state for `symbol`."""
        ticker = self._tickers.pop(symbol, None)
        if ticker is not None:
            if self.ib is not None:
                try:
                    self.ib.cancelMktDepth(ticker.contract, self.smart_depth)
                except Exception:
                    pass
            try:
                ticker.updateEvent -= self._on_ticker_update
            except Exception:
                pass
        old_trade_contract = self._trade_contracts.pop(symbol, None)
        if old_trade_contract is not None and self.ib is not None:
            try:
                self.ib.cancelTickByTickData(old_trade_contract, "AllLast")
            except Exception:
                pass
        old_quote_contract = self._quote_contracts.pop(symbol, None)
        if old_quote_contract is not None and self.ib is not None:
            try:
                self.ib.cancelTickByTickData(old_quote_contract, "BidAsk")
            except Exception:
                pass
        self._nbbo.pop(symbol, None)
        self.books.pop(symbol, None)
        self.last_update_utc.pop(symbol, None)
        self.last_trade_utc_by_symbol.pop(symbol, None)
        self._trade_resub_count.pop(symbol, None)
        self._trade_resub_baseline.pop(symbol, None)
        task = self._backfill_tasks.pop(symbol, None)
        if task is not None and not task.done():
            task.cancel()
        self._instruments.pop(symbol, None)
        for rid, sym in list(self._req_id_to_symbol.items()):
            if sym == symbol:
                self._req_id_to_symbol.pop(rid, None)
        self._drop_queued_symbol(symbol)

    async def update_subscription(self, old_symbol: str, new_symbol: str) -> None:
        """
        Cancel the L2 depth (and tick-by-tick) subscription for `old_symbol`
        and subscribe to `new_symbol` in its place, e.g. to move one of
        IBKR's limited market-depth slots to another ticker at runtime.

        Brief window where the slot has neither: cancel returns ~immediately
        but the new reqMktDepth takes a contract qualify + IBKR roundtrip,
        usually <500ms. Consumers simply see no snapshot for either symbol
        during the swap.

        Returns silently on a no-op (old==new) and on unknown old_symbol.
        Raises ValueError if the new symbol fails to qualify on IBKR.
        """
        ib = self._require_ib()
        old_symbol = old_symbol.upper()
        new_symbol = new_symbol.upper()
        if old_symbol == new_symbol:
            return
        if new_symbol in self._tickers:
            # Target is already subscribed; still cancel the retired symbol so
            # we never leak IBKR depth/tick slots or backfill tasks.
            self._cancel_symbol_subscription(old_symbol)
            return
        if old_symbol not in self._tickers and old_symbol not in self.books:
            # Nothing to cancel; just subscribe the new one.
            await self.subscribe([new_symbol])
            return

        # 1) Cancel the old subscription (depth + tick-by-tick).
        self._cancel_symbol_subscription(old_symbol)

        # 2) Subscribe the new symbol. If qualification fails, restore the old
        # slot so a bad ticker does not leave the session with one dead
        # market-depth subscription.
        try:
            await self.subscribe([new_symbol])
        except Exception:
            try:
                await self.subscribe([old_symbol])
            except Exception as rollback_exc:
                raise RuntimeError(
                    f"IBKR rotate {old_symbol}->{new_symbol} failed, and rollback "
                    f"to {old_symbol} also failed: {rollback_exc}"
                ) from rollback_exc
            raise

    async def start(self, instruments: list[Instrument | str]) -> None:
        await self.connect()
        try:
            await self.subscribe(instruments)
        except BaseException:
            try:
                await self.disconnect()
            finally:
                raise
        self._start_silence_watchdog()

    async def events(self) -> AsyncIterator[BookSnapshot]:
        while self._running or not self._queue.empty():
            try:
                yield await asyncio.wait_for(self._queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                if not self._running:
                    break

    async def next_snapshot(self, *, timeout: float | None = None) -> BookSnapshot:
        if timeout is None:
            return await self._queue.get()
        return await asyncio.wait_for(self._queue.get(), timeout=timeout)

    async def trades(self) -> AsyncIterator[TradePrint]:
        while self._running or not self._trade_queue.empty():
            try:
                yield await asyncio.wait_for(self._trade_queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                if not self._running:
                    break

    async def next_trade(self, *, timeout: float | None = None) -> TradePrint:
        if timeout is None:
            return await self._trade_queue.get()
        return await asyncio.wait_for(self._trade_queue.get(), timeout=timeout)

    def latest(self, symbol: str) -> BookSnapshot | None:
        book = self.books.get(symbol.upper())
        return book.snapshot() if book else None

    def stale_symbols(self, *, older_than_seconds: float) -> list[str]:
        now = datetime.now(timezone.utc)
        stale = []
        for symbol, ts in self.last_update_utc.items():
            if (now - ts).total_seconds() > older_than_seconds:
                stale.append(symbol)
        return stale

    def _on_ticker_update(self, ticker: Any) -> None:
        symbol = ticker.contract.symbol.upper()
        if symbol not in self._tickers:
            return
        self._publish_trade_prints(ticker, symbol)
        if not ticker.domBids and not ticker.domAsks:
            return
        bids = [
            DepthLevel(float(level.price), float(level.size), getattr(level, "marketMaker", None))
            for level in ticker.domBids[: self.depth_rows]
        ]
        asks = [
            DepthLevel(float(level.price), float(level.size), getattr(level, "marketMaker", None))
            for level in ticker.domAsks[: self.depth_rows]
        ]
        snapshot = self.books.setdefault(symbol, OrderBook(symbol)).replace(bids=bids, asks=asks)
        self.last_update_utc[symbol] = snapshot.ts_utc
        if self._book_force_count:
            self._book_force_count = 0        # books healed; stand down
        self._note_data_back("books")
        self._publish(snapshot)

    def _publish(self, snapshot: BookSnapshot) -> None:
        if self._queue.full():
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        self._queue.put_nowait(snapshot)
        if self.store is not None:
            self._snapshot_count += 1
            if self._snapshot_count % self.store_every_n == 0:
                self.store.save_book_snapshot(snapshot)

    def _publish_trade_prints(self, ticker: Any, symbol: str) -> None:
        ticks = list(getattr(ticker, "tickByTicks", []) or [])
        if not ticks:
            return
        # ib_insync appends BidAsk and AllLast ticks to the same list in arrival
        # order, so updating the NBBO cache as we walk gives every print the
        # quote that was standing when it executed.
        published = False
        for tick in ticks:
            if hasattr(tick, "bidPrice"):                # TickByTickBidAsk
                bid = float(getattr(tick, "bidPrice", 0) or 0)
                ask = float(getattr(tick, "askPrice", 0) or 0)
                if bid > 0 and ask > 0:
                    self._nbbo[symbol] = (
                        bid, ask,
                        float(getattr(tick, "bidSize", 0) or 0),
                        float(getattr(tick, "askSize", 0) or 0),
                    )
                continue
            price = float(getattr(tick, "price", 0) or 0)
            size = float(getattr(tick, "size", 0) or 0)
            if price <= 0 or size <= 0:
                continue
            nbbo = self._nbbo.get(symbol)
            trade = TradePrint(
                symbol=symbol,
                price=price,
                size=size,
                ts_utc=getattr(tick, "time", None) or utc_now(),
                exchange=getattr(tick, "exchange", None),
                bid=nbbo[0] if nbbo else None,
                ask=nbbo[1] if nbbo else None,
                bid_size=nbbo[2] if nbbo else None,
                ask_size=nbbo[3] if nbbo else None,
                conditions=str(getattr(tick, "specialConditions", "") or ""),
            )
            if self._trade_queue.full():
                try:
                    self._trade_queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            self._trade_queue.put_nowait(trade)
            published = True
        try:
            ticker.tickByTicks.clear()
        except Exception:
            pass
        if not published:
            return
        now = utc_now()
        self._note_data_back("prints")
        prev = self.last_trade_utc_by_symbol.get(symbol)
        self.last_trade_utc = now                 # trade streams are alive
        self.last_trade_utc_by_symbol[symbol] = now
        self._trade_force_count = 0
        self._trade_resub_count.pop(symbol, None)     # this symbol healed
        self._trade_resub_baseline.pop(symbol, None)
        self._maybe_backfill_gap(symbol, prev, now)

    # ------------------------------------------------------------------
    # Historical catch-up after a print outage
    # ------------------------------------------------------------------

    _HIST_BAR_SECONDS = 5
    _HIST_MAX_CHUNK_SECONDS = 7200      # IBKR cap per request for 5-sec bars
    # US-stock historical TRADES volume arrives in round lots; live prints are
    # in shares. Scale so backfilled volume is comparable with live prints.
    _HIST_VOLUME_LOT = 100.0

    def _maybe_backfill_gap(self, symbol: str, prev: datetime | None, now: datetime) -> None:
        """Prints for `symbol` just resumed. If they were silent long enough to
        leave a gap in the tape (socket outage, tick-by-tick wedge healed by a
        resubscribe or a Gateway restart), fetch the gap from historical bars.
        Triggering on RESUME rather than on reconnect means the gap end is a
        real print, so the window is exact and fires at most once per outage."""
        if self.on_backfill_trades is None or self.backfill_after_gap_seconds <= 0:
            return
        if prev is None:
            return                        # first print this session: no anchor
        start = self._clamp_gap_to_session(prev, now)
        if start is None or (now - start).total_seconds() < self.backfill_after_gap_seconds:
            return
        task = self._backfill_tasks.get(symbol)
        if task is not None and not task.done():
            return
        self._backfill_tasks[symbol] = asyncio.create_task(
            self._backfill_symbol_trades(symbol, start, now),
            name=f"ibkr-backfill-{symbol}")

    def _clamp_gap_to_session(self, prev: datetime, now: datetime) -> datetime | None:
        """Clamp a gap start into today's liquid window: an overnight or
        weekend 'gap' is not an outage, and the recorder is RTH-gated anyway.
        Returns None when no in-session gap exists."""
        et_now = now.astimezone(self._silence_tz)
        if et_now.weekday() >= 5:
            return None
        lo, _hi = self._silence_window
        session_open = et_now.replace(
            hour=lo // 60, minute=lo % 60, second=0, microsecond=0)
        if now <= session_open:
            return None                   # premarket resume: no RTH gap yet
        start = max(prev, session_open.astimezone(timezone.utc))
        return start if start < now else None

    async def _backfill_symbol_trades(self, symbol: str, start: datetime, end: datetime) -> None:
        """Fetch 5s TRADES bars for [start, end) and deliver them as synthetic
        prints (exchange="HIST") via on_backfill_trades. Bars, not ticks: a
        multi-hour gap in a liquid name is 100k+ prints (hundreds of paced
        tick requests), while 5s bars cover it in a couple of requests. HIST
        rows are bar-fidelity only (no NBBO, no per-print sizes) and every
        downstream reader can see the marker."""
        callback = self.on_backfill_trades
        ib = self.ib
        contract = self._trade_contracts.get(symbol)
        if callback is None or ib is None or contract is None:
            return
        spans: list[tuple[datetime, datetime]] = []
        cursor = end
        while cursor > start:
            chunk_start = max(start, cursor - timedelta(seconds=self._HIST_MAX_CHUNK_SECONDS))
            spans.append((chunk_start, cursor))
            cursor = chunk_start
        prints: list[TradePrint] = []
        try:
            for i, (lo, hi) in enumerate(spans):
                if i:                     # pace multi-chunk fetches
                    await asyncio.sleep(self._backfill_chunk_pause)
                duration = max(self._HIST_BAR_SECONDS, int((hi - lo).total_seconds()))
                bars = await ib.reqHistoricalDataAsync(
                    contract,
                    endDateTime=hi,
                    durationStr=f"{duration} S",
                    barSizeSetting="5 secs",
                    whatToShow="TRADES",
                    useRTH=True,
                    formatDate=2,
                )
                for bar in bars or []:
                    ts = getattr(bar, "date", None)
                    if ts is None:
                        continue
                    if getattr(ts, "tzinfo", None) is None:
                        ts = ts.replace(tzinfo=timezone.utc)
                    if not (lo <= ts < hi):
                        continue
                    volume = float(getattr(bar, "volume", 0) or 0)
                    if volume <= 0:
                        continue
                    prints.extend(self._bar_to_prints(symbol, ts, bar, volume))
        except Exception as exc:
            print(f"[IBKRDepthFeed] {symbol} historical catch-up failed after "
                  f"{len(prints)} synthetic prints: {exc}")
        if not prints:
            return
        prints.sort(key=lambda p: p.ts_utc)
        try:
            callback(symbol, prints)
        except Exception as exc:
            print(f"[IBKRDepthFeed] on_backfill_trades({symbol}) raised: {exc}")
            return
        et = self._silence_tz
        print(f"[IBKRDepthFeed] {symbol} print gap "
              f"{start.astimezone(et):%H:%M:%S}-{end.astimezone(et):%H:%M:%S} ET "
              f"backfilled with {len(prints)} synthetic prints from 5s TRADES "
              "bars (exchange=HIST, bar fidelity only; live CVD still misses the gap).")

    def _bar_to_prints(self, symbol: str, ts: datetime, bar: Any, volume: float) -> list[TradePrint]:
        """One 5s TRADES bar -> four synthetic prints that rebuild the exact
        same 5s candle: O/H/L at +0/+1/+2s carry zero size, C at +4s carries
        the whole bar volume, so any 5s-bucketed OHLCV reconstruction matches
        the bar. exchange="HIST" marks them as recovery data everywhere."""
        o = float(getattr(bar, "open", 0) or 0)
        h = float(getattr(bar, "high", 0) or 0)
        low = float(getattr(bar, "low", 0) or 0)
        c = float(getattr(bar, "close", 0) or 0)
        if min(o, h, low, c) <= 0:
            return []

        def _mk(price: float, offset_s: int, size: float) -> TradePrint:
            return TradePrint(symbol=symbol, price=price, size=size,
                              ts_utc=ts + timedelta(seconds=offset_s),
                              exchange="HIST")

        return [_mk(o, 0, 0.0), _mk(h, 1, 0.0), _mk(low, 2, 0.0),
                _mk(c, 4, volume * self._HIST_VOLUME_LOT)]

    def _drop_queued_symbol(self, symbol: str) -> None:
        symbol = symbol.upper()
        self._drop_from_queue(self._queue, symbol)
        self._drop_from_queue(self._trade_queue, symbol)

    @staticmethod
    def _drop_from_queue(queue: asyncio.Queue, symbol: str) -> None:
        kept = []
        while True:
            try:
                item = queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if getattr(item, "symbol", "").upper() != symbol:
                kept.append(item)
        for item in kept:
            queue.put_nowait(item)

    # IB error codes that explain data outages. They are printed (rate-limited)
    # so a mid-day print outage always leaves an explanation in the log.
    _DIAG_CODES = {
        10190: "max tick-by-tick subscriptions reached - prints will stay dead; restart IB Gateway "
               "(it still counts the old subscriptions)",
        10186: "tick-by-tick request rejected",
        10189: "tick-by-tick REFUSED ('not supported') - no prints will be recorded while books may still "
               "work. Restart IB Gateway; if it persists, check the live account's market-data "
               "subscriptions and paper data sharing",
        2172: "IB Gateway version is being desupported - update IB Gateway",
        10197: "no market data during a COMPETING LIVE SESSION (someone logged into this IBKR user "
               "elsewhere, e.g. the mobile app or TWS) - data stops until that session ends",
        1100: "connectivity between IB Gateway and IBKR servers LOST",
        1101: "connectivity RESTORED - market data subscriptions were LOST and must be re-requested",
        1102: "connectivity RESTORED - subscriptions maintained",
        2103: "a market data farm connection is BROKEN",
        2105: "a historical data farm connection is BROKEN",
        2157: "a security definition data farm connection is BROKEN",
        309: "max market-depth subscriptions reached",
        354: "requested market data is not subscribed (permissions)",
        322: "duplicate / invalid request (often a stale subscription id)",
    }

    def _diag_error(self, req_id: int, error_code: int, error_string: str, contract: Any) -> None:
        why = self._DIAG_CODES.get(int(error_code))
        if why is None:
            return
        sym = (self._req_id_to_symbol.get(req_id) or getattr(contract, "symbol", None) or "-")
        key = (int(error_code), str(sym))
        now = utc_now()
        last = self._diag_last.get(key)
        if last is not None and (now - last).total_seconds() < 60:
            return
        self._diag_last[key] = now
        self.ib_errors[int(error_code)] = self.ib_errors.get(int(error_code), 0) + 1
        print(f"[IBKRDepthFeed] IB error {error_code} ({sym}): {why} | {error_string}")

    def _on_error(self, req_id: int, error_code: int, error_string: str, contract: Any) -> None:
        if int(error_code) == 10197 and self.competing_session_since is None:
            self.competing_session_since = utc_now()
            every = int(max(self.data_silence_reconnect_seconds, 0)) or int(self.recovery_interval_seconds)
            print("=" * 70)
            print("[IBKRDepthFeed] MARKET DATA TAKEN BY ANOTHER LOGIN on this IBKR user (mobile app / TWS / "
                  "web). IBKR serves data to one session per user. The engine keeps re-requesting "
                  f"(books every ~{every}s, prints every <= {int(self.recovery_interval_seconds)}s); "
                  "data returns when the other session logs out.")
            print("=" * 70)
        try:
            self._diag_error(req_id, error_code, error_string, contract)
        except Exception:
            pass
        if error_code != 317:
            return
        symbol = self._req_id_to_symbol.get(req_id) or getattr(contract, "symbol", None)
        if not symbol:
            return
        symbol = symbol.upper()
        if symbol not in self._tickers:
            return
        book = self.books.setdefault(symbol, OrderBook(symbol))
        book.clear()
        self._publish(book.snapshot())

    def _to_contract(self, instrument: Instrument) -> Any:
        try:
            from ib_insync import Option, Stock
        except ImportError as exc:
            raise RuntimeError("ib_insync is required for IBKR market depth. Install requirements.txt.") from exc

        if instrument.asset_type.value == "EQUITY":
            return Stock(instrument.symbol, instrument.exchange, instrument.currency)
        if not instrument.expiry or instrument.strike is None or not instrument.right:
            raise ValueError("option market-depth subscriptions require expiry, strike, and right")
        return Option(
            instrument.symbol,
            instrument.expiry,
            instrument.strike,
            _right_value(instrument.right),
            instrument.exchange,
            currency=instrument.currency,
            localSymbol=instrument.local_symbol or "",
        )

    def _require_ib(self) -> Any:
        if self.ib is None:
            raise RuntimeError("IBKRDepthFeed is not connected")
        return self.ib


def _right_value(value: Any) -> str:
    return value.value if hasattr(value, "value") else str(value).upper()[0]
