"""Tests for the OMS no-naked-order invariant (require_protective_stop).

Reuses the scriptable FakeBrokerExecutor and request helpers from the race-test
harness. Run: python -m unittest tests.test_risk_guard -v
"""
from __future__ import annotations

import unittest

from trade_engine.execution.order_manager import NakedOrderError, OrderManager
from trade_engine.models import (
    BrokerName,
    Instrument,
    OrderRequest,
    OrderType,
    RiskBracket,
    TradeInstruction,
)
from tests.test_order_manager_races import FakeBrokerExecutor, limit_req, stop_req


def bracketed_opening(symbol: str = "AAPL", stop: float = 95.0) -> OrderRequest:
    return OrderRequest(
        instrument=Instrument.equity(symbol),
        instruction=TradeInstruction.BUY,
        quantity=1,
        order_type=OrderType.LIMIT,
        limit_price=100.0,
        bracket=RiskBracket(take_profit_limit=110.0, stop_loss_stop=stop),
    )


def bracket_without_stop(symbol: str = "AAPL") -> OrderRequest:
    # A take-profit-only bracket is still naked on the downside.
    return OrderRequest(
        instrument=Instrument.equity(symbol),
        instruction=TradeInstruction.BUY,
        quantity=1,
        order_type=OrderType.LIMIT,
        limit_price=100.0,
        bracket=RiskBracket(take_profit_limit=110.0),
    )


class TestProtectiveStopGuard(unittest.IsolatedAsyncioTestCase):
    def _oms(self, require: bool) -> OrderManager:
        return OrderManager(
            FakeBrokerExecutor(),
            broker_name=BrokerName.SCHWAB,
            require_protective_stop=require,
        )

    async def test_naked_opening_order_blocked_when_enabled(self) -> None:
        oms = self._oms(True)
        with self.assertRaises(NakedOrderError):
            oms.submit(limit_req())  # opening BUY, no bracket
        await oms.shutdown()

    async def test_take_profit_only_bracket_still_blocked(self) -> None:
        oms = self._oms(True)
        with self.assertRaises(NakedOrderError):
            oms.submit(bracket_without_stop())
        await oms.shutdown()

    async def test_opening_order_with_stop_allowed(self) -> None:
        oms = self._oms(True)
        coid = oms.submit(bracketed_opening())
        self.assertIsNotNone(coid)
        await oms.shutdown()

    async def test_closing_order_allowed_without_stop(self) -> None:
        # You must always be able to exit; a standalone protective STOP is itself
        # a closing order (SELL) and must never be blocked.
        oms = self._oms(True)
        coid = oms.submit(stop_req())
        self.assertIsNotNone(coid)
        await oms.shutdown()

    async def test_default_off_preserves_legacy_behavior(self) -> None:
        oms = self._oms(False)
        coid = oms.submit(limit_req())  # naked opening allowed when disabled
        self.assertIsNotNone(coid)
        await oms.shutdown()

    async def test_naked_error_is_a_valueerror(self) -> None:
        # Subclassing ValueError makes it a definitive (non-ambiguous) failure
        # everywhere else in the stack.
        oms = self._oms(True)
        with self.assertRaises(ValueError):
            oms.submit(limit_req())
        await oms.shutdown()


if __name__ == "__main__":
    unittest.main()
