"""
Send one IBKR limit order through the order manager.

Dry run by default: nothing is sent and TWS / IB Gateway is not needed.
Add --live to send it through the TWS or IB Gateway session in
global_config.json (use the paper port first).

    python examples/ibkr_order.py AAPL 1 100.00          # dry run, buy to open
    python examples/ibkr_order.py AAPL 1 100.00 --live   # real order
"""

from __future__ import annotations

import argparse
import asyncio

import _repo_path  # noqa: F401

from trade_engine.brokers.ibkr import IBKRExecutor
from trade_engine.config import EngineConfig
from trade_engine.execution import OrderManager
from trade_engine.models import BrokerName, TradeInstruction
from trade_engine.orders import equity_order


async def main() -> None:
    parser = argparse.ArgumentParser(description="Send one IBKR limit order through the order manager.")
    parser.add_argument("symbol")
    parser.add_argument("quantity", type=int)
    parser.add_argument("limit_price", type=float)
    parser.add_argument("--sell", action="store_true", help="sell to close instead of buy to open")
    parser.add_argument("--live", action="store_true", help="actually send the order")
    args = parser.parse_args()

    cfg = EngineConfig.from_env()
    executor = IBKRExecutor(
        cfg.ibkr.host,
        cfg.ibkr.port,
        cfg.ibkr.client_id_execution,
        dry_run=not args.live,
    )
    await executor.connect()

    oms = OrderManager(
        executor,
        broker_name=BrokerName.IBKR,
        on_order_update=lambda s: print(f"[update] {s.client_order_id} {s.acked_status.value} "
                                        f"broker_id={s.broker_order_id}"),
        on_fill=lambda s, fill: print(f"[fill] {s.client_order_id} {fill}"),
    )

    # IBKR has no push stream wired into the order manager, so the health
    # loop polls each working order for its status.
    health = None
    if args.live:
        health = asyncio.create_task(
            oms.stream_health_loop(silence_seconds=cfg.session.stream_silence_seconds))

    instruction = TradeInstruction.STC if args.sell else TradeInstruction.BTO
    request = equity_order(args.symbol, instruction, args.quantity,
                           order_type="LIMIT", limit_price=args.limit_price)
    coid = oms.submit(request)
    print(f"submitted {coid}{'' if args.live else ' (dry run)'}")

    try:
        await asyncio.sleep(5.0)
        state = oms.state(coid)
        if state is not None:
            print(f"final: {state.acked_status.value} filled={state.filled_quantity}")
    finally:
        if health is not None:
            health.cancel()
            await asyncio.gather(health, return_exceptions=True)
        await oms.shutdown()
        await executor.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
