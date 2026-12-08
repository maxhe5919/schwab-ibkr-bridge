"""Schwab option order symbols, fill parsing, terminal-status safety, and stream reconnect.

Schwab identifies an option by a fixed 21-character symbol: the root
left-justified and space-padded to six characters, then YYMMDD, C/P, and the
strike x 1000 as eight digits ("IBM   260819C00025000"). A single-space form
("ORCL 260116P00022500") is not a valid Schwab symbol, and it also never
matched the padded symbols Schwab returns when listing orders.

Run: python -m unittest tests.test_schwab_option_symbol -v
"""
from __future__ import annotations

import asyncio
import json
import sys
import types
import unittest
from types import SimpleNamespace
from unittest import mock

from trade_engine.brokers.ibkr import IBKRExecutor
from trade_engine.brokers.schwab import (
    SchwabExecutor,
    SchwabOrderEventStream,
    _extract_avg_price,
    parse_schwab_account_activity,
    schwab_option_symbol,
)
from trade_engine.models import Instrument, OptionRight, OrderStatus, TradeInstruction
from trade_engine.orders import option_order


def _opt(symbol: str, strike: float, right="C", expiry: str = "2026-01-16") -> Instrument:
    return Instrument.option(symbol, expiry, strike, right)


class SchwabOptionSymbolTests(unittest.TestCase):
    def test_one_char_root_is_padded_to_six(self):
        self.assertEqual(schwab_option_symbol(_opt("F", 12)), "F     260116C00012000")

    def test_three_char_root_matches_schwab_chain_fixture(self):
        # Same symbol Schwab returns in tests/test_schwab_market_data.py.
        self.assertEqual(schwab_option_symbol(_opt("IBM", 25, "C", "2026-08-19")), "IBM   260819C00025000")

    def test_four_char_root_is_padded_to_six(self):
        self.assertEqual(schwab_option_symbol(_opt("ORCL", 22.5, "P")), "ORCL  260116P00022500")

    def test_six_char_root_has_no_padding(self):
        self.assertEqual(schwab_option_symbol(_opt("GOOGL1", 150, "C")), "GOOGL1260116C00150000")

    def test_lowercase_root_is_uppercased(self):
        self.assertEqual(schwab_option_symbol(_opt("aapl", 105, "C")), "AAPL  260116C00105000")

    def test_fractional_strikes(self):
        cases = {
            22.5: "00022500",
            2.5: "00002500",
            0.5: "00000500",
            22.55: "00022550",   # 22.55 * 1000 is 22549.999...; must round, not truncate
            187.125: "00187125",
            5040: "05040000",
        }
        for strike, digits in cases.items():
            with self.subTest(strike=strike):
                self.assertEqual(schwab_option_symbol(_opt("ORCL", strike, "P")), f"ORCL  260116P{digits}")

    def test_always_21_characters(self):
        for root in ("F", "GE", "IBM", "ORCL", "GOOGL", "GOOGL1"):
            with self.subTest(root=root):
                self.assertEqual(len(schwab_option_symbol(_opt(root, 22.5))), 21)

    def test_expiry_formats_are_equivalent(self):
        for expiry in ("2026-01-16", "20260116", "260116"):
            with self.subTest(expiry=expiry):
                self.assertEqual(schwab_option_symbol(_opt("ORCL", 22.5, "P", expiry)), "ORCL  260116P00022500")

    def test_right_accepts_enum_and_words(self):
        self.assertEqual(schwab_option_symbol(_opt("ORCL", 22.5, OptionRight.PUT)), "ORCL  260116P00022500")
        self.assertEqual(schwab_option_symbol(_opt("ORCL", 22.5, "call")), "ORCL  260116C00022500")

    def test_root_longer_than_six_is_rejected(self):
        with self.assertRaises(ValueError):
            schwab_option_symbol(_opt("TOOLONG", 10))

    def test_missing_contract_fields_are_rejected(self):
        with self.assertRaises(ValueError):
            schwab_option_symbol(Instrument.option("ORCL", "", 22.5, "P"))


class SchwabOptionLegPayloadTests(unittest.TestCase):
    def setUp(self):
        self.executor = SchwabExecutor("test-hash", "test-token", dry_run=True)

    def test_leg_uses_padded_symbol(self):
        leg = self.executor._leg_payload(_opt("ORCL", 22.5, "P"), TradeInstruction.BTO, 3)
        self.assertEqual(leg["instrument"], {"symbol": "ORCL  260116P00022500", "assetType": "OPTION"})
        self.assertEqual(leg["instruction"], "BUY_TO_OPEN")
        self.assertEqual(leg["quantity"], 3)

    def test_local_symbol_takes_precedence(self):
        inst = Instrument.option("ORCL", "2026-01-16", 22.5, "P", local_symbol="ORCL  260116P00022500")
        leg = self.executor._leg_payload(inst, TradeInstruction.BTO, 1)
        self.assertEqual(leg["instrument"]["symbol"], "ORCL  260116P00022500")

    def test_recovery_matches_order_row_listed_by_schwab(self):
        # _payload_matches finds an order whose submit response was lost by
        # comparing it to the rows Schwab lists, which carry the padded symbol.
        request = option_order("ORCL", "2026-01-16", 22.5, "P", "BTO", 2, order_type="LIMIT", limit_price=0.45)
        row = {
            "orderId": 123,
            "orderType": "LIMIT",
            "quantity": 2.0,
            "price": 0.45,
            "orderLegCollection": [{
                "instruction": "BUY_TO_OPEN",
                "instrument": {"symbol": "ORCL  260116P00022500", "assetType": "OPTION"},
            }],
        }
        self.assertTrue(self.executor._payload_matches(row, request))


class SchwabAndIBKRStatusAndFillTests(unittest.TestCase):
    def setUp(self):
        self.schwab = SchwabExecutor("test-hash", "test-token", dry_run=True)
        self.ibkr = IBKRExecutor()

    def test_extract_avg_price_ignores_limit_price_and_uses_execution_legs_vwap(self):
        # Unfilled working limit order must NOT report its limit price as avg_fill_price
        working_payload = {"orderId": 1, "status": "WORKING", "price": 100.0, "quantity": 100, "filledQuantity": 0}
        self.assertIsNone(_extract_avg_price(working_payload))

        # Filled limit order with price improvement must use executionLegs VWAP, not limit "price"
        filled_payload = {
            "orderId": 2,
            "status": "FILLED",
            "price": 100.0,
            "quantity": 100,
            "filledQuantity": 100,
            "orderActivityCollection": [
                {
                    "activityType": "EXECUTION",
                    "executionLegs": [
                        {"price": 99.50, "quantity": 40},
                        {"price": 99.75, "quantity": 60},
                    ],
                }
            ],
        }
        self.assertAlmostEqual(_extract_avg_price(filled_payload), 99.65, places=6)

        # Explicit averageFillPrice still wins when present
        self.assertAlmostEqual(_extract_avg_price({"averageFillPrice": 98.25, "price": 100.0}), 98.25)

    def test_schwab_terminal_partial_fill_not_clobbered_to_active(self):
        for raw_status, expected in (
            ("CANCELED", OrderStatus.CANCELED),
            ("REJECTED", OrderStatus.REJECTED),
            ("EXPIRED", OrderStatus.EXPIRED),
        ):
            payload = {
                "orderId": "901",
                "status": raw_status,
                "quantity": 10,
                "filledQuantity": 4,
                "remainingQuantity": 6,
            }
            upd = self.schwab._parse_order("901", payload)
            self.assertEqual(upd.status, expected)
            self.assertEqual(upd.filled_quantity, 4.0)
            self.assertEqual(upd.remaining_quantity, 6.0)

            stream_upd = parse_schwab_account_activity({"3": json.dumps(payload)})
            self.assertIsNotNone(stream_upd)
            self.assertEqual(stream_upd.status, expected)

        # Non-terminal WORKING with partial fill still becomes PARTIALLY_FILLED
        working = self.schwab._parse_order(
            "902", {"orderId": "902", "status": "WORKING", "quantity": 10, "filledQuantity": 4, "remainingQuantity": 6}
        )
        self.assertEqual(working.status, OrderStatus.PARTIALLY_FILLED)

    def test_ibkr_terminal_partial_fill_not_clobbered_to_active(self):
        for ib_status, expected in (
            ("Cancelled", OrderStatus.CANCELED),
            ("ApiCancelled", OrderStatus.CANCELED),
            ("Inactive", OrderStatus.REJECTED),
        ):
            trade = SimpleNamespace(
                order=SimpleNamespace(orderId=77),
                orderStatus=SimpleNamespace(status=ib_status, filled=3, remaining=7, avgFillPrice=12.5),
            )
            upd = self.ibkr._trade_update(trade)
            self.assertEqual(upd.status, expected)
            self.assertEqual(upd.filled_quantity, 3.0)

        active_trade = SimpleNamespace(
            order=SimpleNamespace(orderId=78),
            orderStatus=SimpleNamespace(status="Submitted", filled=3, remaining=7, avgFillPrice=12.5),
        )
        self.assertEqual(self.ibkr._trade_update(active_trade).status, OrderStatus.PARTIALLY_FILLED)


class SchwabAsyncSafetyAndStreamReconnectTests(unittest.IsolatedAsyncioTestCase):
    async def test_executor_resolves_callable_token_off_event_loop(self):
        # Verify access_token() executes in a worker thread (no running event loop),
        # so SchwabTokenManager.get_access_token_sync() can safely refresh if expiring.
        loop_seen_in_provider: list[bool] = []

        def token_provider() -> str:
            try:
                asyncio.get_running_loop()
                loop_seen_in_provider.append(True)
            except RuntimeError:
                loop_seen_in_provider.append(False)
            return "fresh-token"

        fake_resp = mock.MagicMock()
        fake_resp.raise_for_status.return_value = None
        fake_resp.json.return_value = {
            "orderId": "555",
            "status": "WORKING",
            "quantity": 1,
            "filledQuantity": 0,
            "remainingQuantity": 1,
        }
        fake_session = mock.MagicMock()
        fake_session.get.return_value = fake_resp

        ex = SchwabExecutor("hash", token_provider, session=fake_session)
        upd = await ex.get_order("555")
        self.assertEqual(upd.status, OrderStatus.WORKING)
        self.assertEqual(loop_seen_in_provider, [False])

    async def test_order_event_stream_reconnects_after_disconnect(self):
        ex = SchwabExecutor("hash", lambda: "tok-1", dry_run=True)
        received: list[str] = []
        ex.on_stream_update = lambda u: received.append(f"{u.order_id}:{u.status.value}")

        prefs_calls = 0

        async def _fake_prefs():
            nonlocal prefs_calls
            prefs_calls += 1
            return {
                "streamerInfo": {
                    "streamerSocketUrl": "wss://example.invalid/ws",
                    "schwabClientCustomerId": "cust",
                    "schwabClientCorrelId": "corr",
                    "schwabClientChannel": "N9",
                    "schwabClientFunctionId": "APIAPP",
                }
            }

        ex.get_user_preferences_async = _fake_prefs  # type: ignore[method-assign]
        stream = SchwabOrderEventStream(ex, account_number="123456", reconnect_backoff=(0.01, 0.01))

        connect_attempts = 0

        class _FakeWS:
            def __init__(self, attempt: int) -> None:
                self.attempt = attempt
                self.step = 0

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def send(self, msg: str):
                return None

            async def recv(self) -> str:
                self.step += 1
                if self.step == 1:
                    return json.dumps({"response": [{"command": "LOGIN", "content": {"code": 0}}]})
                if self.attempt == 1:
                    raise ConnectionError("socket dropped by broker")
                # Attempt 2 delivers a real fill event and stops the stream
                if self.step == 2:
                    payload = json.dumps({"orderId": "ORD-99", "status": "FILLED", "filledQuantity": 10})
                    stream.stop()
                    return json.dumps({
                        "data": [{"service": "ACCT_ACTIVITY", "content": [{"3": payload}]}]
                    })
                raise ConnectionError("done")

        def _fake_connect(url: str):
            nonlocal connect_attempts
            connect_attempts += 1
            return _FakeWS(connect_attempts)

        fake_ws_mod = types.SimpleNamespace(connect=_fake_connect)
        with mock.patch.dict(sys.modules, {"websockets": fake_ws_mod}):
            await asyncio.wait_for(stream.run_forever(), timeout=2.0)

        self.assertEqual(connect_attempts, 2)
        self.assertEqual(prefs_calls, 2)
        self.assertEqual(received, ["ORD-99:FILLED"])


class SchwabSubmissionCounterResilienceTests(unittest.TestCase):
    def test_transient_oserror_does_not_block_cancels_or_closes(self):
        import tempfile
        from pathlib import Path
        from trade_engine.brokers.schwab import SchwabSubmissionCounter

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "counter.json"
            counter = SchwabSubmissionCounter(
                path,
                opening_threshold=3500,
                hard_threshold=3950,
            )
            # First real reservation persists cleanly and caches _last_known.
            st = counter.reserve(closing=False, action="place")
            self.assertEqual(st.count, 1)
            # Simulate a transient Windows file-sharing lock on reads:
            # fallback uses last known (1), never hard_threshold (3950).
            with mock.patch.object(Path, "read_text", side_effect=PermissionError("locked")):
                self.assertEqual(counter.state().count, 1)
                self.assertTrue(counter.can_submit(closing=True))
                self.assertTrue(counter.can_submit(closing=False))
            # Fresh counter with no _last_known falls back to opening_threshold
            # (blocks new openings, never blocks closes/cancels at hard_threshold).
            cold = SchwabSubmissionCounter(
                path,
                opening_threshold=3500,
                hard_threshold=3950,
            )
            with mock.patch.object(Path, "read_text", side_effect=PermissionError("locked")):
                self.assertEqual(cold.state().count, 3500)
                self.assertFalse(cold.can_submit(closing=False))
                self.assertTrue(cold.can_submit(closing=True))


if __name__ == "__main__":
    unittest.main()
