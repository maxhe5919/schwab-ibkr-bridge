"""Dry run never touches the network and still gives a full order lifecycle.

Run: python -m unittest tests.test_dry_run -v
"""
from __future__ import annotations

import asyncio
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from trade_engine.brokers.ibkr import IBKRExecutor
from trade_engine.brokers.schwab import SchwabExecutor, SchwabSubmissionCounter
from trade_engine.execution import OrderManager, SchwabRateGate
from trade_engine.models import BrokerName, OrderStatus, OrderType, TradeInstruction
from trade_engine.orders import equity_order


class _NoNetworkSession:
    """Fails the test if the executor tries to send anything."""

    def close(self) -> None:
        pass

    def __getattr__(self, name: str):
        raise AssertionError(f"dry run tried to use the HTTP session ({name})")


def _limit(price: float = 100.0):
    return equity_order("AAPL", TradeInstruction.BTO, 1, order_type=OrderType.LIMIT, limit_price=price)


class TestSchwabDryRun(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.ex = SchwabExecutor("hash", "token", session=_NoNetworkSession(), dry_run=True)

    async def test_full_lifecycle_stays_local(self):
        placed = await self.ex.place_order(_limit(100.0))
        self.assertEqual(placed.status, OrderStatus.ACCEPTED)
        self.assertTrue(placed.order_id.startswith("DRY-RUN-"))
        self.assertEqual(placed.raw["price"], "100.00")

        replaced = await self.ex.replace_order(placed.order_id, _limit(101.0))
        self.assertEqual(replaced.order_id, placed.order_id)
        self.assertEqual(replaced.raw["price"], "101.00")

        canceled = await self.ex.cancel_order(placed.order_id)
        self.assertEqual(canceled.status, OrderStatus.CANCELED)
        self.assertEqual((await self.ex.get_order(placed.order_id)).status, OrderStatus.CANCELED)
        self.assertEqual((await self.ex.cancel_order(placed.order_id)).status, OrderStatus.CANCELED)

    async def test_ids_are_unique_and_unknown_ids_raise(self):
        a = await self.ex.place_order(_limit())
        b = await self.ex.place_order(_limit())
        self.assertNotEqual(a.order_id, b.order_id)
        with self.assertRaises(KeyError):
            await self.ex.get_order("12345")

    async def test_reconciliation_finds_nothing(self):
        found = await self.ex.find_order(_limit(), placed_after=datetime.now(timezone.utc))
        self.assertIsNone(found)


class TestIBKRDryRun(unittest.IsolatedAsyncioTestCase):
    async def test_lifecycle_without_gateway(self):
        ex = IBKRExecutor(dry_run=True)
        await ex.connect()
        self.assertIsNone(ex.ib)
        placed = await ex.place_order(_limit())
        self.assertEqual(placed.broker, BrokerName.IBKR)
        canceled = await ex.cancel_order(placed.order_id)
        self.assertEqual(canceled.status, OrderStatus.CANCELED)
        await ex.disconnect()


class TestOrderManagerDryRun(unittest.IsolatedAsyncioTestCase):
    async def test_submit_then_cancel_through_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            counter = SchwabSubmissionCounter(Path(tmp) / "counter.json")
            ex = SchwabExecutor("hash", "token", counter=counter,
                                session=_NoNetworkSession(), dry_run=True)
            gate = SchwabRateGate(counter, per_minute=120)
            ex.gate_managed = True
            await gate.start()
            oms = OrderManager(ex, broker_name=BrokerName.SCHWAB, rate_gate=gate)
            try:
                coid = oms.submit(_limit())
                await self._wait_for(oms, coid, OrderStatus.ACCEPTED)
                oms.cancel(coid)
                await self._wait_for(oms, coid, OrderStatus.CANCELED)
            finally:
                await oms.shutdown()
                await gate.stop()

    async def _wait_for(self, oms: OrderManager, coid: str, status: OrderStatus) -> None:
        for _ in range(200):
            state = oms.state(coid)
            if state is not None and state.acked_status == status:
                return
            await asyncio.sleep(0.01)
        self.fail(f"{coid} never reached {status.value}; now {oms.state(coid)}")


if __name__ == "__main__":
    unittest.main()
