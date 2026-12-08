"""Live prints keep IBKR's sale-condition string (tick-by-tick specialConditions)
from the feed through the recorder, in IBKR's raw format
(' F I', '   I', '').

Run: python -m unittest tests.test_trade_conditions -v
"""
from __future__ import annotations

import asyncio
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd

from trade_engine.data.ibkr_market_data import IBKRDepthFeed
from trade_engine.data.tick_recorder import TickRecorder
from trade_engine.models import TradePrint

_TS = datetime(2026, 1, 15, 10, 0, tzinfo=ZoneInfo("America/New_York"))


def _publish(*ticks) -> list[TradePrint]:
    feed = IBKRDepthFeed(port=0, client_id=99)
    feed._publish_trade_prints(SimpleNamespace(tickByTicks=list(ticks)), "AAPL")
    out = []
    while not feed._trade_queue.empty():
        out.append(feed._trade_queue.get_nowait())
    return out


class TestFeedKeepsConditions(unittest.TestCase):
    def test_special_conditions_copied_verbatim(self):
        sweep = SimpleNamespace(price=50.00, size=40, time=_TS, exchange="NASDAQ",
                                specialConditions=" F I")
        odd = SimpleNamespace(price=50.01, size=5, time=_TS, exchange="FINRA",
                              specialConditions="   I")
        self.assertEqual([t.conditions for t in _publish(sweep, odd)], [" F I", "   I"])

    def test_missing_or_none_conditions_are_empty(self):
        plain = SimpleNamespace(price=50.00, size=100, time=_TS, exchange="ARCA")
        none = SimpleNamespace(price=50.00, size=100, time=_TS, exchange="ARCA",
                               specialConditions=None)
        self.assertEqual([t.conditions for t in _publish(plain, none)], ["", ""])

    def test_backfill_prints_carry_no_conditions(self):
        feed = IBKRDepthFeed(port=0, client_id=99)
        bar = SimpleNamespace(open=1.0, high=1.2, low=0.9, close=1.1)
        prints = feed._bar_to_prints("AAPL", _TS, bar, 10.0)
        self.assertTrue(prints)
        self.assertTrue(all(p.conditions == "" for p in prints))


class TestRecorderWritesRawConditions(unittest.TestCase):
    def _recorded(self, *trades) -> list[str]:
        with tempfile.TemporaryDirectory() as tmp:
            rec = TickRecorder(tmp)
            rec._running = True
            for trade in trades:
                rec.record_trade(trade)
            asyncio.run(rec._flush_all(force=True))
            part = Path(tmp) / "trades" / "symbol=AAPL" / f"date={_TS:%Y-%m-%d}"
            df = pd.concat([pd.read_parquet(f) for f in sorted(part.glob("*.parquet"))])
            return df.sort_values("price")["conditions"].tolist()

    def test_condition_string_is_not_split_into_characters(self):
        rows = self._recorded(
            TradePrint(symbol="AAPL", price=50.00, size=40, ts_utc=_TS, conditions=" F I"),
            TradePrint(symbol="AAPL", price=50.01, size=100, ts_utc=_TS),
        )
        self.assertEqual(rows, [" F I", ""])

    def test_code_sequences_from_other_sources_are_comma_joined(self):
        other = SimpleNamespace(symbol="AAPL", price=50.00, size=40, ts_utc=_TS,
                                exchange="NASDAQ", conditions=["F", "I"])
        self.assertEqual(self._recorded(other), ["F,I"])


if __name__ == "__main__":
    unittest.main()
