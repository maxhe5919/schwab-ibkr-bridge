"""
Send one Schwab limit order through the order manager.

Dry run by default: the order payload is built and logged, nothing is sent
and no credentials are needed. Add --live to send it to your Schwab account.

    python examples/schwab_order.py AAPL 1 100.00          # dry run, buy to open
    python examples/schwab_order.py AAPL 1 100.00 --live   # real order
    python examples/schwab_order.py AAPL 1 100.00 --cancel-after 10 --live
"""

from __future__ import annotations

import argparse
import asyncio
import tempfile
from pathlib import Path

import _repo_path  # noqa: F401

from trade_engine.brokers.schwab import SchwabExecutor, SchwabOrderEventStream, SchwabSubmissionCounter
from trade_engine.config import EngineConfig
from trade_engine.data.store import SQLiteStore
from trade_engine.execution import OrderManager, SchwabRateGate
from trade_engine.models import BrokerName, TradeInstruction
from trade_engine.orders import equity_order


async def main() -> None:
    parser = argparse.ArgumentParser(description="Send one Schwab limit order through the order manager.")
    parser.add_argument("symbol")
    parser.add_argument("quantity", type=int)
    parser.add_argument("limit_price", type=float)
    parser.add_argument("--sell", action="store_true", help="sell to close instead of buy to open")
    parser.add_argument("--cancel-after", type=float, default=0.0,
                        help="cancel the order after N seconds if it is still working")
    parser.add_argument("--live", action="store_true", help="actually send the order")
    args = parser.parse_args()

    cfg = EngineConfig.from_env()
    # Dry runs get their own counter file so they never spend the live daily budget.
    counter_path = cfg.schwab.counter_path if args.live else Path(tempfile.gettempdir()) / "dry_run_order_counter.json"
    counter = SchwabSubmissionCounter(
        counter_path,
        opening_threshold=cfg.schwab.opening_threshold,
        hard_threshold=cfg.schwab.hard_threshold,
    )
    # Dry run never touches the network, so it needs no token.
    token = cfg.build_schwab_token_manager().get_access_token_sync if args.live else "dry-run"
    executor = SchwabExecutor(
        cfg.schwab.account_hash,
        token,
        counter=counter,
        poll_interval=cfg.schwab.poll_interval_seconds,
        dry_run=not args.live,
    )

    # The gate owns the daily counter and the per-minute budget, so the
    # executor must not count a second time.
    gate = SchwabRateGate(counter, per_minute=cfg.schwab.order_rate_per_minute)
    executor.gate_managed = True
    await gate.start()

    store = SQLiteStore(cfg.sqlite_path) if cfg.sqlite_path else None
    if store is not None:
        store.connect()

    oms = OrderManager(
        executor,
        broker_name=BrokerName.SCHWAB,
        rate_gate=gate,
        store=store,
        on_order_update=lambda s: print(f"[update] {s.client_order_id} {s.acked_status.value} "
                                        f"broker_id={s.broker_order_id}"),
        on_fill=lambda s, fill: print(f"[fill] {s.client_order_id} {fill}"),
        on_closing_only=lambda state: print(f"[gate] closing-only mode: {state}"),
    )
    # The account activity stream is the source of truth for order status.
    executor.on_stream_update = oms.ingest_order_update

    stream = None
    tasks: list[asyncio.Task] = []
    if args.live:
        stream = SchwabOrderEventStream(executor, account_number=cfg.schwab.account_number)
        tasks.append(asyncio.create_task(stream.run_forever(), name="schwab-stream"))
        tasks.append(asyncio.create_task(
            oms.stream_health_loop(silence_seconds=cfg.session.stream_silence_seconds),
            name="stream-health"))

    instruction = TradeInstruction.STC if args.sell else TradeInstruction.BTO
    request = equity_order(args.symbol, instruction, args.quantity,
                           order_type="LIMIT", limit_price=args.limit_price)
    coid = oms.submit(request)          # returns immediately; a worker talks to Schwab
    print(f"submitted {coid}{'' if args.live else ' (dry run)'}")

    try:
        if args.cancel_after > 0:
            await asyncio.sleep(args.cancel_after)
            oms.cancel(coid)
        await asyncio.sleep(5.0)
        state = oms.state(coid)
        if state is not None:
            print(f"final: {state.acked_status.value} filled={state.filled_quantity}")
    finally:
        if stream is not None:
            stream.stop()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await oms.shutdown()
        await gate.stop()
        if store is not None:
            store.close()


if __name__ == "__main__":
    asyncio.run(main())
