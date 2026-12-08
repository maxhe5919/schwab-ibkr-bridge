"""Session-recovery behaviour of IBKRDepthFeed (competing mobile logins, dead
tick-by-tick streams): capped retry interval, explicit subscription cancel
before a forced reconnect, competing-session notice, optional IBC hook.

Run: python -m unittest tests.test_ibkr_recovery -v
"""
from __future__ import annotations

import contextlib
import io
import socket
import threading
import unittest
from datetime import timedelta
from types import SimpleNamespace

from trade_engine.data.ibkr_market_data import IBKRDepthFeed
from trade_engine.models import utc_now


class _RecordingIB:
    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.connected = True

    def isConnected(self) -> bool:
        return self.connected

    def disconnect(self) -> None:
        self.calls.append(("disconnect",))
        self.connected = False

    def cancelMktDepth(self, contract, isSmartDepth=False) -> None:
        self.calls.append(("cancelMktDepth", contract, isSmartDepth))

    def cancelTickByTickData(self, contract, tick_type) -> None:
        self.calls.append(("cancelTickByTick", contract, tick_type))


class RecoveryIntervalTests(unittest.TestCase):
    def test_escalation_is_capped_at_the_recovery_interval(self):
        f = IBKRDepthFeed(trade_silence_reconnect_seconds=180, recovery_interval_seconds=180)
        self.assertEqual(f._escalated(180, 0), 180)
        self.assertEqual(f._escalated(180, 8), 180)                  # was 1620 s
        self.assertEqual(IBKRDepthFeed(recovery_interval_seconds=600)._escalated(180, 8), 600)
        self.assertEqual(IBKRDepthFeed(recovery_interval_seconds=0)._escalated(180, 8), 1620)

    def test_dead_symbol_is_retried_every_few_minutes_after_many_failures(self):
        f = IBKRDepthFeed(trade_silence_reconnect_seconds=180, recovery_interval_seconds=180)
        now = utc_now()
        f._trade_contracts = {"ORCL": object()}
        f._silence_baseline = now - timedelta(hours=2)
        f.last_trade_utc_by_symbol["ORCL"] = now - timedelta(seconds=200)
        f._trade_resub_count["ORCL"] = 8
        f._trade_resub_baseline["ORCL"] = now - timedelta(seconds=190)
        self.assertEqual(f._stale_trade_symbols(now), ["ORCL"])


class ForcedReconnectTests(unittest.TestCase):
    def test_force_cancels_every_subscription_before_disconnecting(self):
        f = IBKRDepthFeed()
        ib = _RecordingIB()
        f.ib = ib
        f._tickers = {"ORCL": SimpleNamespace(contract="cORCL")}
        f._trade_contracts = {"ORCL": "cORCL"}
        f._quote_contracts = {"ORCL": "cORCL"}
        with contextlib.redirect_stdout(io.StringIO()):
            f._force_reconnect("test")
        kinds = [c[0] for c in ib.calls]
        self.assertEqual(kinds, ["cancelMktDepth", "cancelTickByTick", "cancelTickByTick", "disconnect"])
        self.assertEqual({c[2] for c in ib.calls if c[0] == "cancelTickByTick"}, {"AllLast", "BidAsk"})


class CompetingSessionTests(unittest.TestCase):
    def test_10197_announces_once_and_clears_when_data_returns(self):
        f = IBKRDepthFeed()
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            f._on_error(-1, 10197, "No market data during competing live session", None)
            f._on_error(-1, 10197, "again", None)
        self.assertIsNotNone(f.competing_session_since)
        self.assertEqual(buf.getvalue().count("MARKET DATA TAKEN BY ANOTHER LOGIN"), 1)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            f._note_data_back("books")
        self.assertIsNone(f.competing_session_since)
        self.assertIn("market data is back (books)", buf.getvalue())


class IBCHookTests(unittest.TestCase):
    def test_reconnectdata_sent_every_n_failures(self):
        received: list[str] = []
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen(5)
        port = srv.getsockname()[1]

        def serve():
            for _ in range(2):
                try:
                    conn, _ = srv.accept()
                except OSError:
                    return
                with conn:
                    received.append(conn.recv(256).decode().strip())
                    conn.sendall(b"OK\n")

        t = threading.Thread(target=serve, daemon=True)
        t.start()
        f = IBKRDepthFeed(ibc_command_port=port, ibc_reconnect_after=3)
        with contextlib.redirect_stdout(io.StringIO()):
            f._maybe_ibc_reconnect(2, "prints")                         # not yet
            f._maybe_ibc_reconnect(3, "prints")
            f._maybe_ibc_reconnect(6, "prints")
        t.join(timeout=5)
        srv.close()
        self.assertEqual(received, ["RECONNECTDATA", "RECONNECTDATA"])

    def test_disabled_without_port(self):
        f = IBKRDepthFeed()
        self.assertIsNone(f._ibc_command("RECONNECTDATA"))


if __name__ == "__main__":
    unittest.main()
