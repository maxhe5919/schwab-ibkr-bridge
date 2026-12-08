"""Offline unit tests for SchwabTokenManager auth lifecycle & refresh safety.

Run: python -m unittest tests.test_schwab_auth -v
"""
from __future__ import annotations

import asyncio
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from trade_engine.brokers.schwab_auth import (
    SchwabReauthRequired,
    SchwabTokenManager,
)


def _mock_resp(status_code: int, payload: dict | None = None, text: str = "") -> mock.MagicMock:
    resp = mock.MagicMock()
    resp.status_code = status_code
    resp.ok = 200 <= status_code < 300
    resp.text = text or json.dumps(payload or {})
    resp.json.return_value = payload if payload is not None else {}
    return resp


class SchwabTokenManagerTests(unittest.IsolatedAsyncioTestCase):
    async def test_background_refresher_forces_refresh_before_expiry_window(self):
        # Token minted just now (1800s lifetime -> is_expiring(60) is False).
        # The background refresher MUST still refresh on its proactive interval
        # instead of no-oping until the access token lapses.
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "schwab_tokens.json"
            mgr = SchwabTokenManager(
                app_key="key",
                app_secret="secret",
                refresh_token="ref-1",
                access_token="tok-initial",
                token_store_path=store,
            )
            self.assertFalse(mgr.state.is_expiring())

            loop = asyncio.get_running_loop()
            refreshed = asyncio.Event()
            post_calls = 0

            def _fake_post(*args, **kwargs):
                nonlocal post_calls
                post_calls += 1
                loop.call_soon_threadsafe(refreshed.set)
                return _mock_resp(200, {
                    "access_token": f"tok-refreshed-{post_calls}",
                    "refresh_token": "ref-1",
                    "expires_in": 1800,
                })

            with mock.patch("trade_engine.brokers.schwab_auth.requests.post", side_effect=_fake_post):
                await mgr.start_background_refresher(interval_seconds=0.05)
                try:
                    await asyncio.wait_for(refreshed.wait(), timeout=1.5)
                    for _ in range(40):
                        if mgr.state.access_token.startswith("tok-refreshed-"):
                            break
                        await asyncio.sleep(0.02)
                finally:
                    await mgr.stop_background_refresher()

            self.assertGreaterEqual(post_calls, 1)
            self.assertTrue(mgr.state.access_token.startswith("tok-refreshed-"))

    async def test_verify_401_forces_refresh_even_when_token_not_expiring(self):
        mgr = SchwabTokenManager(
            app_key="key",
            app_secret="secret",
            refresh_token="ref-1",
            access_token="tok-revoked",
        )
        self.assertFalse(mgr.state.is_expiring())

        seen_auth_headers: list[str] = []

        def _fake_get(url, headers=None, timeout=None):
            seen_auth_headers.append(headers["Authorization"])
            if len(seen_auth_headers) == 1:
                return _mock_resp(401, text="Unauthorized")
            return _mock_resp(200, {"streamerInfo": []})

        def _fake_post(*args, **kwargs):
            return _mock_resp(200, {
                "access_token": "tok-new",
                "refresh_token": "ref-1",
                "expires_in": 1800,
            })

        with mock.patch("trade_engine.brokers.schwab_auth.requests.get", side_effect=_fake_get), \
             mock.patch("trade_engine.brokers.schwab_auth.requests.post", side_effect=_fake_post):
            res = await mgr.verify()

        self.assertEqual(res, {"streamerInfo": []})
        self.assertEqual(seen_auth_headers, ["Bearer tok-revoked", "Bearer tok-new"])
        self.assertEqual(mgr.state.access_token, "tok-new")

    async def test_async_reauth_callback_runs_from_worker_thread_and_recovers_from_disk(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "schwab_tokens.json"
            cb_fired = asyncio.Event()
            seen_errors: list[SchwabReauthRequired] = []

            async def _on_reauth(exc: SchwabReauthRequired) -> None:
                seen_errors.append(exc)
                cb_fired.set()

            mgr = SchwabTokenManager(
                app_key="key",
                app_secret="secret",
                refresh_token="ref-revoked",
                access_token="tok-old",
                token_store_path=store,
                on_reauth_required=_on_reauth,
            )

            post_calls = 0

            def _fake_post(*args, **kwargs):
                nonlocal post_calls
                post_calls += 1
                return _mock_resp(401, text="refresh token revoked")

            with mock.patch("trade_engine.brokers.schwab_auth.requests.post", side_effect=_fake_post):
                await mgr.start_background_refresher(interval_seconds=0.05)
                try:
                    # First cycle hits 401 -> async on_reauth_required MUST execute on the event loop
                    await asyncio.wait_for(cb_fired.wait(), timeout=1.5)
                    self.assertEqual(len(seen_errors), 1)
                    calls_after_reauth = post_calls

                    # Simulate operator running `python -m trade_engine.brokers.schwab_login`
                    # which writes a brand-new refresh + access token to disk.
                    now = time.time() + 10.0
                    store.write_text(json.dumps({
                        "access_token": "tok-manual-login",
                        "refresh_token": "ref-manual-login",
                        "issued_at": now,
                        "refresh_token_issued_at": now,
                        "expires_in": 1800,
                        "token_type": "Bearer",
                    }), encoding="utf-8")

                    # Background loop must pick up the new disk token without hammering Schwab
                    for _ in range(30):
                        if mgr.state.access_token == "tok-manual-login":
                            break
                        await asyncio.sleep(0.05)
                finally:
                    await mgr.stop_background_refresher()

            self.assertEqual(mgr.state.access_token, "tok-manual-login")
            self.assertEqual(mgr.state.refresh_token, "ref-manual-login")
            self.assertEqual(post_calls, calls_after_reauth)

    async def test_refresh_adopts_fresher_peer_disk_token_without_double_post(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "schwab_tokens.json"
            mgr = SchwabTokenManager(
                app_key="key",
                app_secret="secret",
                refresh_token="ref-1",
                access_token="tok-1",
                token_store_path=store,
            )
            # Peer process refreshes and writes a fresher token to disk
            now = time.time() + 5.0
            store.write_text(json.dumps({
                "access_token": "tok-from-peer",
                "refresh_token": "ref-2",
                "issued_at": now,
                "refresh_token_issued_at": now,
                "expires_in": 1800,
                "token_type": "Bearer",
            }), encoding="utf-8")

            with mock.patch("trade_engine.brokers.schwab_auth.requests.post") as post_mock:
                state = await mgr.refresh(force=True)
                self.assertEqual(state.access_token, "tok-from-peer")
                self.assertEqual(state.refresh_token, "ref-2")
                post_mock.assert_not_called()

    def test_concurrent_save_to_disk_is_atomic_and_leaves_no_tmp_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "schwab_tokens.json"
            mgr = SchwabTokenManager(
                app_key="key",
                app_secret="secret",
                refresh_token="ref-1",
                access_token="tok-0",
                token_store_path=store,
            )
            errors: list[Exception] = []

            def _writer(idx: int) -> None:
                try:
                    for j in range(15):
                        mgr._state.access_token = f"tok-{idx}-{j}"
                        mgr._save_to_disk()
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=_writer, args=(i,)) for i in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            self.assertEqual(errors, [])
            parsed = json.loads(store.read_text(encoding="utf-8"))
            self.assertIn("access_token", parsed)
            tmp_leftovers = [p for p in Path(tmp).iterdir() if p.suffix == ".tmp"]
            self.assertEqual(tmp_leftovers, [])


if __name__ == "__main__":
    unittest.main()
