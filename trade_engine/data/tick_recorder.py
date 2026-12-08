"""
TickRecorder — persist L2 book snapshots, trade prints, and LiveL2Metrics
snapshots to partitioned Parquet for offline analysis.

Design constraints worth knowing
================================
1. The data feed's queues are SINGLE CONSUMER. If the recorder iterated
   `feed.events()` and `feed.trades()` itself, it would steal half the
   events from your other consumers. So the recorder takes input via
   SYNCHRONOUS record_book(snap) / record_trade(trade) calls, invoked from
   the loops that already consume the feed. Only the flush loop is async.

2. Trading must never block on disk I/O. All flushes run inside
   asyncio.to_thread. If the disk falls behind, in-memory buffers can
   grow up to `max_buffer_size`; past that the oldest rows are DROPPED
   and reported at stop(). Recording is best-effort; trading is not.

3. Three tables (books, trades, metrics) with different arrival rates
   are partitioned separately Hive-style so pandas/duckdb/polars can
   load them as logical single tables per (symbol, date).

Why parquet
-----------
- Columnar compression handles repetitive L2 prices well (~10% raw size).
- A typical session of 5 symbols at ~100 book updates/sec produces ~36M
  rows/day — SQLite's row-store insert path can't keep up; CSV is
  ridiculous. Parquet is the standard for this workload.
- pandas, polars, duckdb, pyarrow all read Hive-style partitions natively
  with predicate pushdown.

Schemas
-------
books (long format — one row per visible price level)
    ts_ns: int64, symbol: str, side: 'BID'|'ASK', level: int8,
    price: float64, size: float64, market_maker: str|None

trades
    ts_ns: int64, symbol: str, price: float64, size: float64,
    exchange: str, conditions: str,
    bid, ask, bid_size, ask_size (NBBO at print time, when subscribed)

metrics
    ts_ns, symbol, mid, spread, best_bid, best_ask,
    raw_imbalance, weighted_imbalance,
    cvd, buy_volume, sell_volume, total_volume

Layout on disk
--------------
    base_dir/
      books/symbol=AAPL/date=YYYY-MM-DD/part-<epoch_ns>.parquet
      trades/symbol=AAPL/date=YYYY-MM-DD/part-<epoch_ns>.parquet
      metrics/symbol=AAPL/date=YYYY-MM-DD/part-<epoch_ns>.parquet

Each `part-*.parquet` is one flush. Readers glob the partition directory
to see the day as a single logical table. Example:

    import pandas as pd
    df = pd.read_parquet("state/recordings/metrics/symbol=AAPL/date=YYYY-MM-DD")
"""

from __future__ import annotations

import asyncio
import os
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from trade_engine.data.metrics import LiveL2Metrics
from trade_engine.models import BookSnapshot, TradePrint


def _require_pyarrow():
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
        return pa, pq
    except ImportError as exc:
        raise RuntimeError(
            "TickRecorder requires pyarrow. Install with: pip install pyarrow"
        ) from exc


@dataclass
class _Buffer:
    rows: list[dict[str, Any]] = field(default_factory=list)

    def add(self, row: dict[str, Any]) -> None:
        self.rows.append(row)

    def drain(self) -> list[dict[str, Any]]:
        out = self.rows
        self.rows = []
        return out

    def __len__(self) -> int:
        return len(self.rows)


class TickRecorder:
    """
    Synchronous-write, async-flush recorder.

    Use:
        recorder = TickRecorder(base_dir="state/recordings", metrics=metrics)
        await recorder.start()        # launches the flush task only

        # From inside the loops that consume the feed:
        recorder.record_book(snapshot)
        recorder.record_trade(trade_print)

        await recorder.stop()         # cancels flush task, final flush

    Both record_* methods are sync and non-blocking — they just append
    to in-memory buffers. The flush coroutine wakes every
    `flush_interval_seconds` and writes (via asyncio.to_thread) any buffer
    that crossed `flush_batch_size` — or that has gone
    `flush_max_age_seconds` without a write. The age trigger keeps the
    CURRENT day readable while it is being recorded: without it a quiet
    symbol's trades sit in memory until 5000 rows accumulate, which can
    take many minutes.
    """

    def __init__(
        self,
        base_dir: str | os.PathLike[str],
        *,
        metrics: LiveL2Metrics | None = None,
        flush_interval_seconds: float = 2.0,
        flush_batch_size: int = 5000,
        flush_max_age_seconds: float = 30.0,
        max_buffer_size: int = 200_000,
        compression: str = "zstd",
        sample_metrics_every_n_books: int = 1,
        rth_only: bool = True,
        rth_start: str = "09:29:59",
        rth_end: str = "16:00:00",
        timezone_name: str = "America/New_York",
    ) -> None:
        _require_pyarrow()  # fail fast if missing
        self.base_dir = Path(base_dir)
        self.metrics = metrics
        self.flush_interval_seconds = flush_interval_seconds
        self.flush_batch_size = flush_batch_size
        self.flush_max_age_seconds = flush_max_age_seconds
        self.max_buffer_size = max_buffer_size
        self.compression = compression
        self.sample_metrics_every_n_books = max(1, sample_metrics_every_n_books)
        # RTH gate: whatever time the process was started, recordings begin at
        # rth_start (09:29:59 - one second early so the 09:30:00 prints are
        # never missed) and stop at rth_end sharp. This keeps cumulative-volume
        # counts comparable across days regardless of when the process booted.
        self.rth_only = rth_only
        self._rth_start = tuple(int(x) for x in rth_start.split(":"))
        self._rth_end = tuple(int(x) for x in rth_end.split(":"))
        self._rth_tz = ZoneInfo(timezone_name)
        self._rth_day: date | None = None
        self._rth_bounds: tuple[float, float] = (0.0, 0.0)

        self._book_buffers: dict[str, _Buffer] = {}
        self._trade_buffers: dict[str, _Buffer] = {}
        self._metric_buffers: dict[str, _Buffer] = {}
        self._book_counters: dict[str, int] = {}

        self._flush_task: asyncio.Task | None = None
        self._running = False
        self._dropped_rows: dict[str, int] = {}
        self._last_flush: dict[tuple[str, str], float] = {}   # (kind, symbol) -> monotonic
        # Per (kind, symbol) lock so concurrent flushes for the same partition
        # don't race; different partitions can flush in parallel.
        self._flush_locks: dict[tuple[str, str], asyncio.Lock] = {}

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        self.base_dir.mkdir(parents=True, exist_ok=True)
        if self._flush_task is not None and not self._flush_task.done():
            return
        self._running = True
        self._flush_task = asyncio.create_task(self._flush_loop(), name="recorder-flush")

    async def stop(self) -> None:
        self._running = False
        if self._flush_task is not None:
            self._flush_task.cancel()
            try:
                await self._flush_task
            except (asyncio.CancelledError, Exception):
                pass
            self._flush_task = None
        await self._flush_all(force=True)
        if any(self._dropped_rows.values()):
            print(f"[TickRecorder] WARNING: dropped rows during session: {self._dropped_rows}")

    # ------------------------------------------------------------------
    # Public record API (sync, non-blocking)
    # ------------------------------------------------------------------

    def _in_rth(self, ts_utc: datetime) -> bool:
        if not self.rth_only:
            return True
        et = ts_utc.astimezone(self._rth_tz)
        if et.date() != self._rth_day:
            self._rth_day = et.date()
            sh, sm, ss = self._rth_start
            eh, em, es = self._rth_end
            self._rth_bounds = (
                et.replace(hour=sh, minute=sm, second=ss, microsecond=0).timestamp(),
                et.replace(hour=eh, minute=em, second=es, microsecond=0).timestamp(),
            )
        lo, hi = self._rth_bounds
        return lo <= ts_utc.timestamp() < hi

    def record_book(self, snap: BookSnapshot) -> None:
        """Buffer one BookSnapshot. Call it from the loop that consumes feed.events()."""
        if not self._running:
            return
        if not self._in_rth(snap.ts_utc):
            return
        ts_ns = self._ts_ns(snap.ts_utc)
        symbol = snap.symbol
        buf = self._book_buffers.setdefault(symbol, _Buffer())
        for level_idx, level in enumerate(snap.bids):
            buf.add({
                "ts_ns": ts_ns, "symbol": symbol, "side": "BID",
                "level": int(level_idx), "price": float(level.price),
                "size": float(level.size), "market_maker": level.market_maker,
            })
        for level_idx, level in enumerate(snap.asks):
            buf.add({
                "ts_ns": ts_ns, "symbol": symbol, "side": "ASK",
                "level": int(level_idx), "price": float(level.price),
                "size": float(level.size), "market_maker": level.market_maker,
            })
        self._check_backpressure(self._book_buffers, symbol, "books")

        self._book_counters[symbol] = self._book_counters.get(symbol, 0) + 1
        if (
            self.metrics is not None
            and self._book_counters[symbol] % self.sample_metrics_every_n_books == 0
        ):
            self._record_metrics_snapshot(snap, ts_ns)

    def record_trade(self, trade: TradePrint) -> None:
        """Buffer one TradePrint. Call it from the loop that consumes feed.trades()."""
        if not self._running:
            return
        if not self._in_rth(trade.ts_utc):
            return
        ts_ns = self._ts_ns(trade.ts_utc)
        symbol = trade.symbol
        # Raw SIP condition string (' F I'), stored as-is; a sequence of
        # codes from another source is comma-joined.
        conditions = getattr(trade, "conditions", "") or ""
        buf = self._trade_buffers.setdefault(symbol, _Buffer())
        buf.add({
            "ts_ns": ts_ns, "symbol": symbol,
            "price": float(trade.price), "size": float(trade.size),
            "exchange": getattr(trade, "exchange", "") or "",
            "conditions": conditions if isinstance(conditions, str) else ",".join(conditions),
            # NBBO at print time (tick-by-tick BidAsk stream); None if not subscribed.
            "bid": getattr(trade, "bid", None),
            "ask": getattr(trade, "ask", None),
            "bid_size": getattr(trade, "bid_size", None),
            "ask_size": getattr(trade, "ask_size", None),
        })
        self._check_backpressure(self._trade_buffers, symbol, "trades")

    def _record_metrics_snapshot(self, snap: BookSnapshot, ts_ns: int) -> None:
        if self.metrics is None:
            return
        try:
            ms = self.metrics.snapshot(snap.symbol)
        except Exception:
            return
        if ms is None:
            return
        cvd = getattr(ms, "cvd", None)
        imb = getattr(ms, "imbalance", None)
        row = {
            "ts_ns": ts_ns,
            "symbol": snap.symbol,
            "mid": float(snap.mid) if snap.mid is not None else None,
            "spread": float(snap.spread) if snap.spread is not None else None,
            "best_bid": float(snap.best_bid.price) if snap.best_bid else None,
            "best_ask": float(snap.best_ask.price) if snap.best_ask else None,
            "raw_imbalance": float(imb.volume_imbalance) if imb and imb.volume_imbalance is not None else None,
            "weighted_imbalance": float(imb.weighted_imbalance) if imb and imb.weighted_imbalance is not None else None,
            "cvd": float(cvd.cumulative_delta) if cvd else None,
            "buy_volume": float(cvd.buy_volume) if cvd else None,
            "sell_volume": float(cvd.sell_volume) if cvd else None,
            "total_volume": float(cvd.total_volume) if cvd else None,
        }
        buf = self._metric_buffers.setdefault(snap.symbol, _Buffer())
        buf.add(row)
        self._check_backpressure(self._metric_buffers, snap.symbol, "metrics")

    # ------------------------------------------------------------------
    # Flushing
    # ------------------------------------------------------------------

    async def _flush_loop(self) -> None:
        try:
            while self._running:
                await asyncio.sleep(self.flush_interval_seconds)
                await self._flush_all(force=False)
        except asyncio.CancelledError:
            return

    async def _flush_all(self, *, force: bool) -> None:
        await asyncio.gather(
            self._flush_kind("books", self._book_buffers, force=force),
            self._flush_kind("trades", self._trade_buffers, force=force),
            self._flush_kind("metrics", self._metric_buffers, force=force),
        )

    async def _flush_kind(self, kind: str, buffers: dict[str, _Buffer], *, force: bool) -> None:
        now = time.monotonic()
        for symbol in list(buffers.keys()):
            buf = buffers[symbol]
            if len(buf) == 0:
                continue
            age = now - self._last_flush.setdefault((kind, symbol), now)
            if not force and len(buf) < self.flush_batch_size and age < self.flush_max_age_seconds:
                continue
            self._last_flush[(kind, symbol)] = now
            rows = buf.drain()
            lock = self._flush_locks.setdefault((kind, symbol), asyncio.Lock())
            async with lock:
                await asyncio.to_thread(self._write_parquet, kind, symbol, rows)

    def _write_parquet(self, kind: str, symbol: str, rows: list[dict[str, Any]]) -> None:
        pa, pq = _require_pyarrow()
        if not rows:
            return
        first_ts_ns = rows[0]["ts_ns"]
        date_str = datetime.fromtimestamp(first_ts_ns / 1e9, tz=timezone.utc).strftime("%Y-%m-%d")
        part_dir = self.base_dir / kind / f"symbol={symbol}" / f"date={date_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        path = part_dir / f"part-{first_ts_ns}.parquet"
        # Write to a .tmp name and rename into place: a hard kill mid-write
        # (supervisor terminate, crash) must never leave a truncated
        # *.parquet for readers to choke on — orphaned .tmp files are
        # invisible to every "*.parquet" glob and harmless.
        tmp = part_dir / f"part-{first_ts_ns}.parquet.tmp"
        # Strip the redundant `symbol` column — it's already encoded in the
        # partition path. Storing it twice both wastes space AND breaks
        # Hive-aware readers (they infer it as a dictionary partition column
        # and conflict with the inline string column).
        slim = [{k: v for k, v in r.items() if k != "symbol"} for r in rows]
        try:
            table = pa.Table.from_pylist(slim)
            pq.write_table(table, tmp, compression=self.compression)
            os.replace(tmp, path)
        except Exception as e:
            print(f"[TickRecorder] write failed for {path}: {e}; rows lost: {len(rows)}")
            try:
                tmp.unlink()
            except OSError:
                pass

    def _check_backpressure(self, buffers: dict[str, _Buffer], symbol: str, kind: str) -> None:
        buf = buffers[symbol]
        if len(buf) <= self.max_buffer_size:
            return
        drop = len(buf) - int(self.max_buffer_size * 0.75)
        buf.rows = buf.rows[drop:]
        key = f"{kind}:{symbol}"
        self._dropped_rows[key] = self._dropped_rows.get(key, 0) + drop

    @staticmethod
    def _ts_ns(ts) -> int:
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        return int(ts.timestamp() * 1_000_000_000)
