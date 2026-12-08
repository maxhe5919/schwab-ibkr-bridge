"""
Print live Level II metrics once per second: best bid/ask, raw and
distance-weighted book imbalance, and cumulative volume delta (CVD).

Needs TWS or IB Gateway running with API access and your own market depth
subscriptions.

    python examples/monitor_l2_metrics.py              # symbols from global_config.json
    python examples/monitor_l2_metrics.py AAPL MSFT    # override the symbols
"""

from __future__ import annotations

import argparse
import asyncio

import _repo_path  # noqa: F401

from trade_engine.config import EngineConfig
from trade_engine.data import IBKRDepthFeed, LiveL2Metrics


def _fmt(value: float | None, digits: int = 2) -> str:
    return "-" if value is None else f"{value:.{digits}f}"


async def main() -> None:
    parser = argparse.ArgumentParser(description="Print live Level II metrics.")
    parser.add_argument("symbols", nargs="*", help="defaults to global_config.json symbols")
    args = parser.parse_args()

    cfg = EngineConfig.from_env()
    symbols = [s.upper() for s in args.symbols] or cfg.market_data_symbols

    feed = IBKRDepthFeed(
        host=cfg.ibkr.host,
        port=cfg.ibkr.port,
        client_id=cfg.ibkr.client_id_data,
        depth_rows=cfg.ibkr.depth_rows,
        smart_depth=cfg.ibkr.smart_depth,
        subscribe_trades=cfg.ibkr.subscribe_trades,
        subscribe_bidask=cfg.ibkr.subscribe_bidask,
    )
    metrics = LiveL2Metrics(
        levels=cfg.l2_metrics.levels,
        half_life_distance=cfg.l2_metrics.half_life_distance,
        tick_size=cfg.l2_metrics.tick_size,
    )
    await feed.start(symbols)

    async def consume_books() -> None:
        async for snapshot in feed.events():
            metrics.update_book(snapshot)

    async def consume_trades() -> None:
        async for trade in feed.trades():
            metrics.update_trade(trade)

    async def report_loop() -> None:
        while True:
            await asyncio.sleep(1.0)
            rows = []
            for symbol in symbols:
                snap = metrics.snapshot(symbol)
                if snap is None:
                    continue
                book = snap.book
                cvd = snap.cvd.cumulative_delta if snap.cvd is not None else 0.0
                rows.append(
                    f"{symbol} "
                    f"bid={_fmt(book.best_bid.price if book.best_bid else None)} "
                    f"ask={_fmt(book.best_ask.price if book.best_ask else None)} "
                    f"imb={_fmt(snap.imbalance.volume_imbalance, 3)} "
                    f"wimb={_fmt(snap.imbalance.weighted_imbalance, 3)} "
                    f"cvd={cvd:,.0f}"
                )
            if rows:
                print(" | ".join(rows))

    try:
        await asyncio.gather(consume_books(), consume_trades(), report_loop())
    finally:
        await feed.disconnect()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
