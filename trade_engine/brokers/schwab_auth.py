"""
Schwab OAuth2 token manager.

Schwab Trader API uses OAuth2 with two token classes:

  - access_token: 30-minute lifetime, used as Bearer in every REST/stream call.
    Refreshed AUTOMATICALLY by this module.
  - refresh_token: 7-DAY lifetime, used to mint new access_tokens. After 7
    days, the user MUST re-authenticate via the browser-based OAuth2 redirect
    flow. Schwab does not extend this through API calls — this is a hard
    policy, not a bug in our code.

The painful one is the refresh_token. To avoid being interrupted mid-trading
day, this module:

  1. Tracks the refresh_token's age explicitly (refresh_token_issued_at).
  2. Reports a health level (HEALTHY -> WARN at 5d -> LOUD at 6d -> EXPIRES_SOON
     at ~6.75d -> EXPIRED at 7d).
  3. Calls `on_reauth_required` when a refresh attempt returns 4xx, so the
     engine can flip into closing-only mode and you can re-auth on your
     schedule (never mid-trade).
  4. Run `python -m trade_engine.brokers.schwab_login` once a week
     to mint a fresh refresh_token interactively.

Public surface
--------------
    mgr = SchwabTokenManager(
        app_key=os.environ["SCHWAB_APP_KEY"],
        app_secret=os.environ["SCHWAB_APP_SECRET"],
        refresh_token=os.environ["SCHWAB_REFRESH_TOKEN"],
        token_store_path="state/schwab_tokens.json",
        on_reauth_required=engine_closing_only_callback,
    )

    await mgr.get_access_token()      # auto-refreshes if expiring
    await mgr.verify()                # GET /trader/v1/userPreference
    health, days_left = mgr.refresh_token_health()
    if health == "EXPIRES_SOON":
        # Refuse to start trading; force re-auth before market open.
        raise SystemExit("Run python -m trade_engine.brokers.schwab_login")
"""

from __future__ import annotations

import asyncio
import base64
from contextlib import nullcontext
import json
import os
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional

import requests

from trade_engine.file_lock import file_lock, manual_lock_path


SCHWAB_BASE_URL = "https://api.schwabapi.com"
SCHWAB_TOKEN_URL = f"{SCHWAB_BASE_URL}/v1/oauth/token"
SCHWAB_VERIFY_URL = f"{SCHWAB_BASE_URL}/trader/v1/userPreference"
SCHWAB_AUTHORIZE_URL = f"{SCHWAB_BASE_URL}/v1/oauth/authorize"

# access_token: refresh inside this window before expiry
REFRESH_SAFETY_SECONDS = 60
# Proactive background refresh interval (access_token lasts 30 min)
BACKGROUND_REFRESH_SECONDS = 25 * 60

# refresh_token: Schwab policy is 7 days
REFRESH_TOKEN_TOTAL_SECONDS = 7 * 24 * 3600
REFRESH_TOKEN_WARN_AT_DAYS = 5.0           # informational
REFRESH_TOKEN_LOUD_AT_DAYS = 6.0           # please re-auth tonight
REFRESH_TOKEN_EXPIRES_SOON_HOURS = 6.0     # < 6 hours left: REFUSE to start


class SchwabAuthError(RuntimeError):
    """Generic Schwab auth failure."""


class SchwabReauthRequired(SchwabAuthError):
    """Raised when refresh_token is expired/revoked — operator must re-auth."""


@dataclass
class TokenState:
    """In-memory + on-disk token state."""

    access_token: str
    refresh_token: str
    issued_at: float                                # when access_token was minted
    refresh_token_issued_at: float = 0.0            # when refresh_token was minted
    expires_in: int = 1800                          # access_token lifetime, s
    scope: Optional[str] = None
    token_type: str = "Bearer"

    @property
    def expires_at(self) -> float:
        return self.issued_at + float(self.expires_in)

    def is_expiring(self, safety_seconds: int = REFRESH_SAFETY_SECONDS) -> bool:
        return time.time() >= self.expires_at - safety_seconds

    @property
    def refresh_token_age_seconds(self) -> float:
        if self.refresh_token_issued_at <= 0:
            # Unknown age — treat as "just minted" rather than expired
            return 0.0
        return time.time() - self.refresh_token_issued_at

    @property
    def refresh_token_age_days(self) -> float:
        return self.refresh_token_age_seconds / 86400.0

    @property
    def refresh_token_remaining_seconds(self) -> float:
        return max(0.0, REFRESH_TOKEN_TOTAL_SECONDS - self.refresh_token_age_seconds)


class SchwabTokenManager:
    """
    OAuth2 token lifecycle manager for Schwab Trader API.

    Handles access_token refresh automatically. Reports refresh_token health
    so the operator can re-auth on a controlled schedule (never mid-trade).
    """

    def __init__(
        self,
        app_key: str,
        app_secret: str,
        refresh_token: str,
        *,
        access_token: str | None = None,
        token_store_path: str | os.PathLike[str] | None = None,
        token_url: str = SCHWAB_TOKEN_URL,
        verify_url: str = SCHWAB_VERIFY_URL,
        request_timeout: float = 10.0,
        on_reauth_required: Callable[[SchwabReauthRequired], Awaitable[None] | None] | None = None,
        on_health_warning: Callable[[str, float], Awaitable[None] | None] | None = None,
    ) -> None:
        # app_key + app_secret are OAuth client credentials — they are NEVER
        # persisted to disk by this class, so they must be set in env (.env).
        # refresh_token is allowed to be empty IF a token store on disk has one;
        # after the first run it rotates and lives in token_store_path.
        missing = [
            name for name, val in
            (("app_key", app_key), ("app_secret", app_secret))
            if not val
        ]
        if missing:
            raise SchwabAuthError(
                f"SchwabTokenManager is missing required env var(s): "
                f"{', '.join('SCHWAB_' + m.upper() for m in missing)}. "
                "Set them in .env or as environment variables."
            )
        self.app_key = app_key
        self.app_secret = app_secret
        self.token_url = token_url
        self.verify_url = verify_url
        self.request_timeout = request_timeout
        self.token_store_path = Path(token_store_path) if token_store_path else None
        self.on_reauth_required = on_reauth_required
        self.on_health_warning = on_health_warning
        self._lock = asyncio.Lock()
        self._sync_lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._last_health: str | None = None  # for transition-only logging

        loaded = self._load_from_disk()
        if loaded is not None:
            self._state: TokenState = loaded
            # If the on-disk refresh_token differs from the env-provided one,
            # the disk wins (it's been rotated since).
            if loaded.refresh_token != refresh_token:
                pass  # silently prefer disk
        else:
            # No disk state — must have refresh_token from env for first run.
            if not refresh_token:
                raise SchwabAuthError(
                    "No token store at "
                    f"{self.token_store_path} and no SCHWAB_REFRESH_TOKEN in env. "
                    "Either set SCHWAB_REFRESH_TOKEN (for first run) or run the "
                    "Schwab login flow to mint the token store."
                )
            self._state = TokenState(
                access_token=access_token or "",
                refresh_token=refresh_token,
                issued_at=time.time() if access_token else 0.0,
                refresh_token_issued_at=time.time(),
            )
            self._save_to_disk()

        self._bg_task: asyncio.Task[None] | None = None

    # ------------------------------------------------------------------
    # Public API — token access
    # ------------------------------------------------------------------

    async def get_access_token(self) -> str:
        self._capture_loop()
        if not self._state.access_token or self._state.is_expiring():
            await self.refresh()
        return self._state.access_token

    def get_access_token_sync(self) -> str:
        if self._state.access_token and not self._state.is_expiring():
            return self._state.access_token
        with self._sync_lock:
            if (
                self._reload_if_fresher_on_disk()
                and self._state.access_token
                and not self._state.is_expiring()
            ):
                return self._state.access_token
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            self._refresh_blocking(force=False)
            return self._state.access_token
        raise SchwabAuthError(
            "Token expiring inside an event loop context — await get_access_token() instead"
        )

    async def refresh(self, *, force: bool = False) -> TokenState:
        self._capture_loop()
        async with self._lock:
            prev_token = self._state.access_token
            reloaded = self._reload_if_fresher_on_disk()
            if not force and self._state.access_token and not self._state.is_expiring():
                return self._state
            if (
                force
                and reloaded
                and self._state.access_token
                and self._state.access_token != prev_token
                and not self._state.is_expiring()
            ):
                return self._state
            return await asyncio.to_thread(
                self._refresh_blocking,
                force=force,
                rejected_token=prev_token if force else None,
            )

    async def verify(self) -> dict[str, Any]:
        self._capture_loop()
        token = await self.get_access_token()
        response = await asyncio.to_thread(
            requests.get,
            self.verify_url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=self.request_timeout,
        )
        if response.status_code == 401:
            await self.refresh(force=True)
            token = self._state.access_token
            response = await asyncio.to_thread(
                requests.get,
                self.verify_url,
                headers={"Authorization": f"Bearer {token}"},
                timeout=self.request_timeout,
            )
        if not response.ok:
            raise SchwabAuthError(
                f"Schwab verify failed: HTTP {response.status_code}: {response.text[:300]}"
            )
        return response.json()

    # ------------------------------------------------------------------
    # Public API — refresh_token age & health
    # ------------------------------------------------------------------

    def refresh_token_health(self) -> tuple[str, float]:
        """
        Returns (health_level, days_remaining).

        Health levels:
          HEALTHY        — > 2 days remaining
          WARN           — 1 to 2 days remaining (was day 5-6 of lifetime)
          LOUD           — 6 to 24 hours remaining (re-auth tonight)
          EXPIRES_SOON   — < 6 hours remaining (refuse to start; re-auth NOW)
          EXPIRED        — 7+ days old, definitely needs re-auth
        """
        remaining = self._state.refresh_token_remaining_seconds
        days = remaining / 86400.0
        hours = remaining / 3600.0

        if remaining <= 0:
            return ("EXPIRED", 0.0)
        if hours < REFRESH_TOKEN_EXPIRES_SOON_HOURS:
            return ("EXPIRES_SOON", days)
        if days < 1.0:
            return ("LOUD", days)
        if days < 2.0:
            return ("WARN", days)
        return ("HEALTHY", days)

    def must_refuse_startup(self) -> str | None:
        """Pre-flight check for the engine. Returns a human-readable reason
        if we shouldn't start trading, else None."""
        health, days = self.refresh_token_health()
        if health in ("EXPIRES_SOON", "EXPIRED"):
            return (
                f"Schwab refresh_token has {days*24:.1f} hours of life left. "
                f"Re-auth now via: python -m trade_engine.brokers.schwab_login "
                f"— refusing to start to avoid mid-day interruption."
            )
        return None

    # ------------------------------------------------------------------
    # Public API — background refresher
    # ------------------------------------------------------------------

    async def start_background_refresher(
        self, *, interval_seconds: float = BACKGROUND_REFRESH_SECONDS
    ) -> None:
        self._capture_loop()
        if self._bg_task is not None and not self._bg_task.done():
            return
        self._bg_task = asyncio.create_task(self._background_loop(interval_seconds))

    async def stop_background_refresher(self) -> None:
        if self._bg_task is not None:
            self._bg_task.cancel()
            try:
                await self._bg_task
            except (asyncio.CancelledError, Exception):
                pass
            self._bg_task = None
        # Ensure any in-flight _refresh_blocking worker thread finishes writing
        # and releases file handles before shutdown completes.
        def _drain() -> None:
            with self._sync_lock:
                pass
        await asyncio.to_thread(_drain)

    @property
    def state(self) -> TokenState:
        return self._state

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _capture_loop(self) -> None:
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            pass

    def _disk_lock(self):
        if self.token_store_path is None:
            return nullcontext()
        return file_lock(manual_lock_path(self.token_store_path))

    def _reload_if_fresher_on_disk(self) -> bool:
        loaded = self._load_from_disk()
        if loaded is None:
            return False
        is_fresher = (
            loaded.issued_at > self._state.issued_at + 1e-6
            or (
                loaded.refresh_token != self._state.refresh_token
                and loaded.refresh_token_issued_at >= self._state.refresh_token_issued_at
            )
            or (not self._state.access_token and bool(loaded.access_token))
        )
        if not is_fresher:
            return False
        self._state = loaded
        return True

    def _refresh_blocking(
        self,
        *,
        force: bool = False,
        rejected_token: str | None = None,
    ) -> TokenState:
        with self._sync_lock, self._disk_lock():
            prev_token = rejected_token if rejected_token is not None else self._state.access_token
            reloaded = self._reload_if_fresher_on_disk()
            if not force and self._state.access_token and not self._state.is_expiring():
                return self._state
            if (
                force
                and reloaded
                and self._state.access_token
                and self._state.access_token != prev_token
                and not self._state.is_expiring()
            ):
                return self._state

            auth_header = "Basic " + base64.b64encode(
                f"{self.app_key}:{self.app_secret}".encode()
            ).decode()
            data = {
                "grant_type": "refresh_token",
                "refresh_token": self._state.refresh_token,
            }
            try:
                response = requests.post(
                    self.token_url,
                    headers={
                        "Authorization": auth_header,
                        "Content-Type": "application/x-www-form-urlencoded",
                    },
                    data=data,
                    timeout=self.request_timeout,
                )
            except requests.RequestException as exc:
                raise SchwabAuthError(f"Schwab token request failed: {exc}") from exc
            if response.status_code in (400, 401):
                exc = SchwabReauthRequired(
                    f"Schwab refresh failed: HTTP {response.status_code}: {response.text[:300]}. "
                    "Re-run: python -m trade_engine.brokers.schwab_login"
                )
                self._fire_reauth_callback(exc)
                raise exc
            if not response.ok:
                raise SchwabAuthError(
                    f"Schwab token endpoint error: HTTP {response.status_code}: {response.text[:300]}"
                )

            payload = response.json()
            old_refresh = self._state.refresh_token
            new_refresh = str(payload.get("refresh_token") or old_refresh)
            # If Schwab rotated the refresh_token, restart the 7-day clock
            if new_refresh != old_refresh:
                refresh_issued_at = time.time()
            else:
                refresh_issued_at = self._state.refresh_token_issued_at or time.time()

            new_state = TokenState(
                access_token=str(payload["access_token"]),
                refresh_token=new_refresh,
                issued_at=time.time(),
                refresh_token_issued_at=refresh_issued_at,
                expires_in=int(payload.get("expires_in", 1800)),
                scope=payload.get("scope"),
                token_type=str(payload.get("token_type", "Bearer")),
            )
            self._state = new_state
            self._save_to_disk()
            return new_state

    async def _background_loop(self, interval: float) -> None:
        self._capture_loop()
        needs_reauth = False
        last_transient_error = False
        try:
            while True:
                if needs_reauth:
                    # Do not hammer Schwab with a revoked refresh_token; check
                    # disk periodically so a manual schwab_login recovers fast.
                    await asyncio.sleep(min(float(interval), 30.0))
                    if self._reload_if_fresher_on_disk():
                        needs_reauth = False
                        self._emit_health_if_changed()
                        if self._state.access_token and not self._state.is_expiring():
                            continue
                    else:
                        continue
                else:
                    if last_transient_error:
                        sleep_s = min(float(interval), 30.0)
                    elif self._state.access_token and self._state.issued_at > 0:
                        until_safety = self._state.expires_at - REFRESH_SAFETY_SECONDS - time.time()
                        sleep_s = min(float(interval), max(0.0, until_safety))
                    else:
                        sleep_s = 0.0
                    if sleep_s > 0:
                        await asyncio.sleep(sleep_s)

                try:
                    await self.refresh(force=True)
                    needs_reauth = False
                    last_transient_error = False
                except SchwabReauthRequired:
                    # Already surfaced via callback; keep loop alive so a
                    # later manual re-auth that writes a new token file is
                    # picked up.
                    needs_reauth = True
                    last_transient_error = False
                except (SchwabAuthError, requests.RequestException):
                    last_transient_error = True
                # Health check + warning emission
                self._emit_health_if_changed()
        except asyncio.CancelledError:
            return

    def _emit_health_if_changed(self) -> None:
        health, days = self.refresh_token_health()
        if health == self._last_health:
            return
        self._last_health = health
        if health == "HEALTHY":
            return  # don't spam on the happy path
        msg = (
            f"[Schwab auth] refresh_token health = {health}; "
            f"{days*24:.1f} hours remaining. "
            f"Re-auth via: python -m trade_engine.brokers.schwab_login"
        )
        print(msg, file=sys.stderr)
        cb = self.on_health_warning
        if cb is not None:
            try:
                result = cb(health, days)
                if asyncio.iscoroutine(result):
                    asyncio.create_task(result)
            except Exception:
                pass

    def _fire_reauth_callback(self, exc: SchwabReauthRequired) -> None:
        cb = self.on_reauth_required
        if cb is None:
            return
        try:
            result = cb(exc)
            if asyncio.iscoroutine(result):
                # We may be inside a worker thread (asyncio.to_thread) — schedule
                # on the captured event loop rather than calling get_event_loop().
                loop = self._loop
                if loop is not None and not loop.is_closed() and loop.is_running():
                    asyncio.run_coroutine_threadsafe(result, loop)
                else:
                    try:
                        running = asyncio.get_running_loop()
                        running.create_task(result)
                    except RuntimeError:
                        result.close()
        except Exception:
            pass

    def _load_from_disk(self) -> TokenState | None:
        if self.token_store_path is None or not self.token_store_path.exists():
            return None
        try:
            data = json.loads(self.token_store_path.read_text(encoding="utf-8"))
            return TokenState(
                access_token=str(data["access_token"]),
                refresh_token=str(data["refresh_token"]),
                issued_at=float(data["issued_at"]),
                refresh_token_issued_at=float(data.get("refresh_token_issued_at", 0.0)),
                expires_in=int(data.get("expires_in", 1800)),
                scope=data.get("scope"),
                token_type=str(data.get("token_type", "Bearer")),
            )
        except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError):
            return None

    def _save_to_disk(self) -> None:
        if self.token_store_path is None:
            return
        self.token_store_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "access_token": self._state.access_token,
            "refresh_token": self._state.refresh_token,
            "issued_at": self._state.issued_at,
            "refresh_token_issued_at": self._state.refresh_token_issued_at,
            "expires_in": self._state.expires_in,
            "scope": self._state.scope,
            "token_type": self._state.token_type,
        }
        with self._disk_lock():
            tmp_path: Path | None = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    dir=self.token_store_path.parent,
                    prefix=f".{self.token_store_path.name}.",
                    suffix=".tmp",
                    delete=False,
                ) as fh:
                    tmp_path = Path(fh.name)
                    json.dump(payload, fh, indent=2, sort_keys=True)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_path, self.token_store_path)
            finally:
                if tmp_path is not None and tmp_path.exists():
                    try:
                        tmp_path.unlink()
                    except OSError:
                        pass
            # The token store holds the refresh_token (a live credential). Restrict it
            # to owner read/write so other local users can't read it. Best-effort:
            # chmod only affects the owner bit on Windows and must never break token
            # persistence, hence the guard.
            try:
                os.chmod(self.token_store_path, 0o600)
            except OSError:
                pass
