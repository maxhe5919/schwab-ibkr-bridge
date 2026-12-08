"""
Record IBKR Level II books, trade prints and live metrics to Parquet.

Needs TWS or IB Gateway running with API access and your own market depth
subscriptions. Files land under recorder.base_dir (default state/recordings),
partitioned by dataset, symbol and date. By default only regular trading
hours are recorded; set "recorder": {"rth_only": false} to record everything.

    python examples/record_l2.py              # symbols from global_config.json
    python examples/record_l2.py AAPL MSFT    # override the symbols
"""

from __future__ import annotations

import argparse
import asyncio

import _repo_path  # noqa: F401

from trade_engine.config import EngineConfig
from trade_engine.data import IBKRDepthFeed, LiveL2Metrics, SQLiteStore, TickRecorder


async def main() -> None:
    parser = argparse.ArgumentParser(description="Record IBKR Level II data to Parquet.")
    parser.add_argument("symbols", nargs="*", help="defaults to global_config.json symbols")
    args = parser.parse_args()

    cfg = EngineConfig.from_env()
    symbols = [s.upper() for s in args.symbols] or cfg.market_data_symbols

    store = None
    if cfg.ibkr.store_book_snapshots and cfg.sqlite_path:
        store = SQLiteStore(cfg.sqlite_path)
        store.connect()

    ib = cfg.ibkr
    feed = IBKRDepthFeed(
        host=ib.host,
        port=ib.port,
        client_id=ib.client_id_data,
        depth_rows=ib.depth_rows,
        smart_depth=ib.smart_depth,
        subscribe_trades=ib.subscribe_trades,
        subscribe_bidask=ib.subscribe_bidask,
        store=store,
        data_silence_reconnect_seconds=ib.data_silence_reconnect_seconds,
        trade_silence_reconnect_seconds=ib.trade_silence_reconnect_seconds,
        data_silence_window=(cfg.session.start_time, cfg.session.end_time),
        data_silence_timezone=cfg.session.timezone,
        backfill_after_gap_seconds=ib.backfill_after_gap_seconds,
        recovery_interval_seconds=ib.recovery_interval_seconds,
        ibc_command_port=ib.ibc_command_port,
        ibc_reconnect_after=ib.ibc_reconnect_after,
    )
    metrics = LiveL2Metrics(
        levels=cfg.l2_metrics.levels,
        half_life_distance=cfg.l2_metrics.half_life_distance,
        tick_size=cfg.l2_metrics.tick_size,
    )
    rec = cfg.recorder
    recorder = TickRecorder(
        rec.base_dir,
        metrics=metrics,
        flush_interval_seconds=rec.flush_interval_seconds,
        flush_batch_size=rec.flush_batch_size,
        flush_max_age_seconds=rec.flush_max_age_seconds,
        max_buffer_size=rec.max_buffer_size,
        compression=rec.compression,
        sample_metrics_every_n_books=rec.sample_metrics_every_n_books,
        rth_only=rec.rth_only,
        rth_start=rec.rth_start,
        rth_end=rec.rth_end,
        timezone_name=cfg.session.timezone,
    )

    # After a print outage the feed rebuilds the gap from 5s historical bars.
    # Those synthetic prints go to the recorder only, never into live CVD.
    def on_backfill(symbol: str, prints: list) -> None:
        for trade in prints:
            recorder.record_trade(trade)

    feed.on_backfill_trades = on_backfill

    await recorder.start()
    await feed.start(symbols)
    print(f"recording {', '.join(symbols)} to {rec.base_dir} (Ctrl+C to stop)")

    async def consume_books() -> None:
        async for snapshot in feed.events():
            metrics.update_book(snapshot)     # update metrics first,
            recorder.record_book(snapshot)    # then record book + metrics row

    async def consume_trades() -> None:
        async for trade in feed.trades():
            metrics.update_trade(trade)
            recorder.record_trade(trade)

    try:
        await asyncio.gather(consume_books(), consume_trades())
    finally:
        await feed.disconnect()
        await recorder.stop()
        if store is not None:
            store.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
