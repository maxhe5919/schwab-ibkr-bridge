from __future__ import annotations

import asyncio
import json
import logging
import os
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

import requests

from trade_engine.brokers.base import BrokerExecutor, DryRunBook
from trade_engine.file_lock import file_lock, manual_lock_path
from trade_engine.models import (
    AssetType,
    BrokerName,
    Instrument,
    OrderRequest,
    OrderStatus,
    OrderType,
    OrderUpdate,
    RiskBracket,
)
from trade_engine.orders import opposite_closing_instruction, schwab_instruction, schwab_price


SCHWAB_BASE_URL = "https://api.schwabapi.com/trader/v1"
log = logging.getLogger(__name__)

SCHWAB_STATUS_MAP = {
    "ACCEPTED": OrderStatus.ACCEPTED,
    "AWAITING_PARENT_ORDER": OrderStatus.PENDING,
    "AWAITING_CONDITION": OrderStatus.PENDING,
    "AWAITING_STOP_CONDITION": OrderStatus.PENDING,
    "AWAITING_MANUAL_REVIEW": OrderStatus.PENDING,
    "AWAITING_UR_OUT": OrderStatus.PENDING,
    "PENDING_ACTIVATION": OrderStatus.PENDING,
    "QUEUED": OrderStatus.WORKING,
    "WORKING": OrderStatus.WORKING,
    "PENDING_CANCEL": OrderStatus.PENDING_CANCEL,
    "PENDING_REPLACE": OrderStatus.PENDING_REPLACE,
    "REPLACED": OrderStatus.REPLACED,
    "FILLED": OrderStatus.FILLED,
    "CANCELED": OrderStatus.CANCELED,
    "CANCELLED": OrderStatus.CANCELED,
    "REJECTED": OrderStatus.REJECTED,
    "EXPIRED": OrderStatus.EXPIRED,
    "NEW": OrderStatus.NEW,
    "UNKNOWN": OrderStatus.UNKNOWN,
}


class SchwabSubmissionLimitError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class SubmissionCounterState:
    day: str
    count: int


class SchwabSubmissionCounter:
    """Conservative JSON-backed counter for Schwab order submissions."""

    def __init__(
        self,
        path: str | os.PathLike[str] = "schwab_order_counter.json",
        *,
        opening_threshold: int = 3900,
        hard_threshold: int = 3950,
    ) -> None:
        self.path = Path(path)
        self.opening_threshold = opening_threshold
        self.hard_threshold = hard_threshold
        self._lock = threading.Lock()
        self._last_known: SubmissionCounterState | None = None

    def state(self) -> SubmissionCounterState:
        with self._lock, file_lock(manual_lock_path(self.path)):
            return self._read_unlocked()

    def can_submit(self, *, closing: bool) -> bool:
        state = self.state()
        if state.count >= self.hard_threshold:
            return False
        if not closing and state.count >= self.opening_threshold:
            return False
        return True

    def reserve(self, *, closing: bool, action: str) -> SubmissionCounterState:
        with self._lock, file_lock(manual_lock_path(self.path)):
            state = self._read_unlocked()
            if state.count >= self.hard_threshold:
                raise SchwabSubmissionLimitError(
                    f"Schwab submission hard threshold reached ({state.count}/{self.hard_threshold}); blocked {action}"
                )
            if not closing and state.count >= self.opening_threshold:
                raise SchwabSubmissionLimitError(
                    "Schwab opening threshold reached "
                    f"({state.count}/{self.opening_threshold}); blocked new opening order"
                )
            next_state = SubmissionCounterState(day=state.day, count=state.count + 1)
            self._write_unlocked(next_state)
            return next_state

    def _read_unlocked(self) -> SubmissionCounterState:
        today = date.today().isoformat()
        if not self.path.exists():
            st = SubmissionCounterState(day=today, count=0)
            self._last_known = st
            return st
        raw_text: str | None = None
        last_os_err: OSError | None = None
        for attempt in range(3):
            try:
                raw_text = self.path.read_text(encoding="utf-8")
                break
            except OSError as exc:
                last_os_err = exc
                if attempt < 2:
                    time.sleep(0.02 * (attempt + 1))
        if raw_text is None:
            # Transient file-sharing lock on Windows must NOT block cancels or closing orders.
            if self._last_known is not None and self._last_known.day == today:
                log.warning(
                    "Schwab counter read error (%s); using last known count %d",
                    last_os_err,
                    self._last_known.count,
                )
                return self._last_known
            log.warning(
                "Schwab counter unreadable (%s); pausing new openings at %d while keeping closes/cancels open",
                last_os_err,
                self.opening_threshold,
            )
            return SubmissionCounterState(day=today, count=self.opening_threshold)
        try:
            data = json.loads(raw_text)
        except json.JSONDecodeError:
            if self._last_known is not None and self._last_known.day == today:
                return self._last_known
            return SubmissionCounterState(day=today, count=self.opening_threshold)
        if data.get("day") != today:
            st = SubmissionCounterState(day=today, count=0)
            self._last_known = st
            return st
        st = SubmissionCounterState(day=today, count=int(data.get("count", 0)))
        self._last_known = st
        return st

    def _write_unlocked(self, state: SubmissionCounterState) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {"day": state.day, "count": state.count, "updated_at_utc": datetime.now(timezone.utc).isoformat()}
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.path.parent,
                prefix=f".{self.path.name}.",
                suffix=".tmp",
                delete=False,
            ) as fh:
                tmp_path = Path(fh.name)
                json.dump(payload, fh, indent=2, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, self.path)
        finally:
            if tmp_path is not None and tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
        self._last_known = state


class SchwabExecutor(BrokerExecutor):
    def __init__(
        self,
        account_hash: str,
        access_token: str | Callable[[], str],
        *,
        base_url: str = SCHWAB_BASE_URL,
        counter: SchwabSubmissionCounter | None = None,
        timeout: float = 15,
        poll_interval: float = 0.35,
        rate_limiter: Any = None,
        session: requests.Session | None = None,
        dry_run: bool = False,
    ) -> None:
        self.account_hash = account_hash
        self.access_token = access_token
        self.base_url = base_url.rstrip("/")
        self.counter = counter or SchwabSubmissionCounter()
        self.timeout = timeout
        self.poll_interval = poll_interval
        self.rate_limiter = rate_limiter
        self.session = session or requests.Session()
        self.dry_run = dry_run
        self._dry = DryRunBook(BrokerName.SCHWAB)
        self._stream_updates: dict[str, OrderUpdate] = {}
        self._stream_event = asyncio.Event()
        # OMS hook: when set, every stream-parsed OrderUpdate is forwarded
        # to this callback. The OMS uses this to treat the stream as the
        # source of truth (race-handling Rule 1).
        self.on_stream_update: Callable[[OrderUpdate], None] | None = None
        # When True, the executor SKIPS counter.reserve() and rate_limiter
        # pacing because an outer gate (SchwabRateGate) is doing it. This
        # prevents the daily counter from being incremented twice per
        # broker call when the OMS owns rate-limiting.
        self.gate_managed: bool = False

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        self.session.close()

    async def place_order(
        self,
        request: OrderRequest,
        *,
        wait: bool = False,
        timeout: float | None = None,
    ) -> OrderUpdate:
        if self.dry_run:
            return self._dry.place(self._build_payload(request), client_order_id=request.client_order_id)

        payload = self._build_payload(request)
        if not self.gate_managed:
            self.counter.reserve(closing=request.is_closing, action="place_order")
            await self._pace()
        response = await self._send(
            self.session.post,
            self._orders_url(),
            json=payload,
        )
        self._raise_for_status(response)
        order_id = self._extract_order_id(response)
        update = OrderUpdate(
            BrokerName.SCHWAB,
            order_id,
            OrderStatus.ACCEPTED,
            client_order_id=request.client_order_id,
            raw={"headers": dict(response.headers)},
        )
        if wait:
            return await self.wait_for_order(order_id, timeout=timeout)
        return update

    async def cancel_order(self, order_id: str) -> OrderUpdate:
        if self.dry_run:
            return self._dry.cancel(order_id)
        current = await self.get_order(order_id)
        if current.status.is_terminal:
            return current

        if not self.gate_managed:
            self.counter.reserve(closing=True, action="cancel_order")
            await self._pace()
        response = await self._send(
            self.session.delete,
            self._order_url(order_id),
        )
        if response.status_code in {400, 404, 409}:
            return await self.get_order(order_id)
        self._raise_for_status(response)
        return await self.wait_for_order(order_id, timeout=5)

    async def replace_order(self, order_id: str, request: OrderRequest) -> OrderUpdate:
        if self.dry_run:
            return self._dry.replace(order_id, self._build_payload(request))
        current = await self.get_order(order_id)
        if current.status.is_terminal:
            return current

        payload = self._build_payload(request)
        if not self.gate_managed:
            self.counter.reserve(closing=request.is_closing, action="replace_order")
            await self._pace()
        response = await self._send(
            self.session.put,
            self._order_url(order_id),
            json=payload,
        )
        if response.status_code in {400, 404, 409}:
            return await self.get_order(order_id)
        self._raise_for_status(response)
        new_order_id = self._extract_order_id(response) or order_id
        return await self.get_order(new_order_id)

    async def get_order(self, order_id: str) -> OrderUpdate:
        if self.dry_run:
            return self._dry.get(order_id)
        await self._pace()
        response = await self._send(
            self.session.get,
            self._order_url(order_id),
        )
        self._raise_for_status(response)
        return self._parse_order(order_id, response.json())

    async def list_orders(self, *, from_entered: datetime, to_entered: datetime) -> list[dict[str, Any]]:
        """GET all account orders in a time window. Unthrottled (read-only)."""
        if self.dry_run:
            return []
        await self._pace()
        params = {
            "fromEnteredTime": _schwab_time(from_entered),
            "toEnteredTime": _schwab_time(to_entered),
        }
        response = await self._send(
            self.session.get,
            self._orders_url(),
            params=params,
        )
        self._raise_for_status(response)
        data = response.json()
        return data if isinstance(data, list) else []

    async def find_order(
        self,
        request: OrderRequest,
        *,
        placed_after: datetime,
        exclude_order_ids: set[str] | None = None,
    ) -> OrderUpdate | None:
        """
        Reconciliation for an ambiguous place (POST timed out after Schwab may
        have accepted it). Schwab's individual Trader API does not echo a
        client order id, so we list recent orders and match on payload shape.

        Residual risk: two identical unmapped orders placed in the same window
        are indistinguishable; we pick the most recently entered and the caller
        excludes ids it already owns.
        """
        exclude = exclude_order_ids or set()
        slack = timedelta(seconds=120)
        rows = await self.list_orders(
            from_entered=placed_after - slack,
            to_entered=datetime.now(timezone.utc) + slack,
        )
        candidates: list[dict[str, Any]] = []
        for row in rows:
            oid = str(row.get("orderId") or "")
            if not oid or oid in exclude:
                continue
            if self._payload_matches(row, request):
                candidates.append(row)
        if not candidates:
            return None
        candidates.sort(key=lambda r: str(r.get("enteredTime") or ""), reverse=True)
        best = candidates[0]
        return self._parse_order(str(best.get("orderId")), best)

    def _payload_matches(self, row: dict[str, Any], request: OrderRequest) -> bool:
        """True if a listed order row plausibly is `request` (same shape)."""
        expected = self._single_order_payload(request)
        if str(row.get("orderType") or "").upper() != expected["orderType"]:
            return False
        if _float(row.get("quantity"), -1) != float(request.quantity):
            return False
        for price_key in ("price", "stopPrice"):
            if price_key in expected:
                row_value = row.get(price_key)
                if row_value is None or schwab_price(_float(row_value, 0.0)) != expected[price_key]:
                    return False
        legs = row.get("orderLegCollection") or []
        if not legs:
            return False
        expected_leg = expected["orderLegCollection"][0]
        leg = legs[0]
        instrument = leg.get("instrument") or {}
        if str(instrument.get("symbol") or "").upper() != str(expected_leg["instrument"]["symbol"]).upper():
            return False
        if str(leg.get("instruction") or "").upper() != str(expected_leg["instruction"]).upper():
            return False
        return True

    async def wait_for_order(self, order_id: str, *, timeout: float | None = None) -> OrderUpdate:
        if self.dry_run:
            return self._dry.get(order_id)
        timeout = timeout if timeout is not None else 30
        loop = asyncio.get_running_loop()
        start = loop.time()

        while True:
            stream_update = self._stream_updates.get(str(order_id))
            if stream_update and stream_update.status.is_terminal:
                return stream_update

            try:
                polled = await self.get_order(order_id)
            except requests.HTTPError as exc:
                response = getattr(exc, "response", None)
                if response is None or response.status_code != 404 or loop.time() - start >= timeout:
                    raise
                await asyncio.sleep(self.poll_interval)
                continue
            if polled.status.is_terminal:
                return polled

            if loop.time() - start >= timeout:
                return polled

            try:
                await asyncio.wait_for(self._stream_event.wait(), timeout=self.poll_interval)
                self._stream_event.clear()
            except asyncio.TimeoutError:
                pass

    def ingest_stream_event(self, event: dict[str, Any]) -> None:
        update = parse_schwab_account_activity(event)
        if update is None:
            return
        self._stream_updates[update.order_id] = update
        self._stream_event.set()
        # Forward to the OMS as the source-of-truth feed (race Rule 1).
        cb = self.on_stream_update
        if cb is not None:
            try:
                cb(update)
            except Exception:
                # Never let a downstream consumer break the stream.
                pass

    def get_user_preferences(self) -> dict[str, Any]:
        if self.rate_limiter is not None:
            raise RuntimeError("use get_user_preferences_async when a rate limiter is configured")
        response = self.session.get(f"{self.base_url}/userPreference", headers=self._headers(), timeout=self.timeout)
        self._raise_for_status(response)
        return response.json()

    async def get_user_preferences_async(self) -> dict[str, Any]:
        await self._pace()
        response = await self._send(
            self.session.get,
            f"{self.base_url}/userPreference",
        )
        self._raise_for_status(response)
        return response.json()

    def _build_payload(self, request: OrderRequest) -> dict[str, Any]:
        parent = self._single_order_payload(request)
        if request.bracket is None:
            return parent

        if request.is_closing:
            raise ValueError("Schwab bracket orders are only built for opening orders")
        children = self._bracket_children(request, request.bracket)
        if not children:
            raise ValueError("bracket must include take_profit_limit or stop_loss_stop")
        parent["orderStrategyType"] = "TRIGGER"
        parent["childOrderStrategies"] = (
            [{"orderStrategyType": "OCO", "childOrderStrategies": children}] if len(children) > 1 else children
        )
        return parent

    def _single_order_payload(self, request: OrderRequest) -> dict[str, Any]:
        order_type = {
            OrderType.MARKET: "MARKET",
            OrderType.LIMIT: "LIMIT",
            OrderType.STOP: "STOP",
            OrderType.STOP_LIMIT: "STOP_LIMIT",
        }[request.order_type]

        payload: dict[str, Any] = {
            "complexOrderStrategyType": "NONE",
            "orderType": order_type,
            "session": request.session,
            "duration": request.time_in_force.value,
            "orderStrategyType": "SINGLE",
            "orderLegCollection": [self._leg_payload(request.instrument, request.instruction, request.quantity)],
        }
        if request.limit_price is not None:
            payload["price"] = schwab_price(request.limit_price)
        if request.stop_price is not None:
            payload["stopPrice"] = schwab_price(request.stop_price)
        return payload

    def _bracket_children(self, request: OrderRequest, bracket: RiskBracket) -> list[dict[str, Any]]:
        exit_instruction = opposite_closing_instruction(request)
        children: list[dict[str, Any]] = []
        if bracket.take_profit_limit is not None:
            children.append(
                self._single_order_payload(
                    OrderRequest(
                        instrument=request.instrument,
                        instruction=exit_instruction,
                        quantity=request.quantity,
                        order_type=OrderType.LIMIT,
                        limit_price=bracket.take_profit_limit,
                        time_in_force=request.time_in_force,
                        session=request.session,
                    )
                )
            )
        if bracket.stop_loss_stop is not None:
            stop_type = OrderType.STOP_LIMIT if bracket.stop_loss_limit is not None else OrderType.STOP
            children.append(
                self._single_order_payload(
                    OrderRequest(
                        instrument=request.instrument,
                        instruction=exit_instruction,
                        quantity=request.quantity,
                        order_type=stop_type,
                        stop_price=bracket.stop_loss_stop,
                        limit_price=bracket.stop_loss_limit,
                        time_in_force=request.time_in_force,
                        session=request.session,
                    )
                )
            )
        return children

    def _leg_payload(self, instrument: Instrument, instruction: Any, quantity: int) -> dict[str, Any]:
        symbol = instrument.local_symbol or instrument.symbol
        if instrument.asset_type == AssetType.OPTION and not instrument.local_symbol:
            symbol = schwab_option_symbol(instrument)
        return {
            "instruction": schwab_instruction(instrument, instruction),
            "quantity": quantity,
            "instrument": {
                "symbol": symbol,
                "assetType": "OPTION" if instrument.asset_type == AssetType.OPTION else "EQUITY",
            },
        }

    def _parse_order(self, fallback_order_id: str, payload: dict[str, Any]) -> OrderUpdate:
        order_id = str(payload.get("orderId") or fallback_order_id)
        status_text = str(payload.get("status") or "UNKNOWN").upper()
        status = SCHWAB_STATUS_MAP.get(status_text, OrderStatus.UNKNOWN)
        quantity = _float(payload.get("quantity"), 0)
        filled = _float(payload.get("filledQuantity"), 0)
        remaining = _float(payload.get("remainingQuantity"), max(0, quantity - filled))
        if not status.is_terminal and filled > 0 and remaining > 0:
            status = OrderStatus.PARTIALLY_FILLED
        return OrderUpdate(
            broker=BrokerName.SCHWAB,
            order_id=order_id,
            status=status,
            filled_quantity=filled,
            remaining_quantity=remaining,
            avg_fill_price=_extract_avg_price(payload),
            client_order_id=str(payload.get("tag") or payload.get("clientOrderId") or "") or None,
            raw=payload,
        )

    def _orders_url(self) -> str:
        return f"{self.base_url}/accounts/{self.account_hash}/orders"

    def _order_url(self, order_id: str) -> str:
        return f"{self._orders_url()}/{order_id}"

    def _headers(self) -> dict[str, str]:
        token = self.access_token() if callable(self.access_token) else self.access_token
        return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    async def _send(
        self,
        fn: Callable[..., requests.Response],
        url: str,
        **kwargs: Any,
    ) -> requests.Response:
        """Execute a requests call off the event loop, resolving headers inside the
        worker thread so a callable token provider (e.g. get_access_token_sync)
        can refresh an expiring token safely."""
        def _call() -> requests.Response:
            return fn(url, headers=self._headers(), timeout=self.timeout, **kwargs)
        return await asyncio.to_thread(_call)

    async def _pace(self) -> None:
        if self.rate_limiter is not None:
            await self.rate_limiter.acquire()

    @staticmethod
    def _raise_for_status(response: requests.Response) -> None:
        try:
            response.raise_for_status()
        except requests.HTTPError as exc:
            body = response.text[:500]
            raise requests.HTTPError(f"{exc}; body={body}", response=response) from exc

    @staticmethod
    def _extract_order_id(response: requests.Response) -> str:
        location = response.headers.get("Location") or response.headers.get("location") or ""
        if not location:
            return ""
        path = urlparse(location).path
        return path.rstrip("/").split("/")[-1]


class SchwabOrderEventStream:
    """Account activity stream; the OMS treats parsed order events as truth."""

    _RECONNECT_BACKOFF = (1.0, 2.0, 5.0, 10.0, 30.0)

    def __init__(
        self,
        executor: SchwabExecutor,
        *,
        account_number: str,
        request_id_start: int = 1,
        reconnect_backoff: tuple[float, ...] | None = None,
    ) -> None:
        self.executor = executor
        self.account_number = account_number
        self.request_id_start = request_id_start
        self._request_id = request_id_start
        self._running = False
        self._backoff = reconnect_backoff if reconnect_backoff is not None else self._RECONNECT_BACKOFF
        self._stop_event: asyncio.Event | None = None
        self._active_ws: Any = None

    async def run_forever(self) -> None:
        try:
            import websockets
        except ImportError as exc:
            raise RuntimeError("websockets is required for Schwab account activity streaming") from exc

        self._running = True
        self._stop_event = asyncio.Event()
        backoff_idx = 0

        try:
            while self._running:
                try:
                    prefs = await self.executor.get_user_preferences_async()
                    info = (
                        prefs["streamerInfo"][0]
                        if isinstance(prefs.get("streamerInfo"), list)
                        else prefs["streamerInfo"]
                    )
                    url = _streamer_info(info, "streamerSocketUrl", "streamer_socket_url")
                    token = await asyncio.to_thread(self._resolve_token)

                    async with websockets.connect(url) as ws:
                        self._active_ws = ws
                        try:
                            await ws.send(json.dumps(self._login_request(info, token=token)))
                            await ws.recv()
                            await ws.send(json.dumps(self._account_activity_request(info)))
                            backoff_idx = 0

                            while self._running:
                                raw = await ws.recv()
                                message = json.loads(raw)
                                for event in _iter_account_activity(message):
                                    self.executor.ingest_stream_event(event)
                        finally:
                            self._active_ws = None
                except asyncio.CancelledError:
                    self._running = False
                    raise
                except Exception as exc:
                    if not self._running:
                        break
                    delay = self._backoff[min(backoff_idx, len(self._backoff) - 1)] if self._backoff else 1.0
                    backoff_idx += 1
                    log.warning(
                        "Schwab account activity stream disconnected (%s); reconnecting in %.1fs",
                        exc,
                        delay,
                    )
                    if delay > 0 and self._stop_event is not None:
                        try:
                            await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                            break
                        except asyncio.TimeoutError:
                            pass
        finally:
            self._running = False
            self._active_ws = None

    def stop(self) -> None:
        self._running = False
        if self._stop_event is not None:
            self._stop_event.set()
        ws = self._active_ws
        if ws is not None and hasattr(ws, "close"):
            try:
                loop = asyncio.get_running_loop()
                loop.create_task(ws.close())
            except RuntimeError:
                pass

    def _resolve_token(self) -> str:
        return (
            self.executor.access_token()
            if callable(self.executor.access_token)
            else self.executor.access_token
        )

    def _next_request_id(self) -> str:
        self._request_id += 1
        return str(self._request_id)

    def _login_request(self, info: dict[str, Any], *, token: str | None = None) -> dict[str, Any]:
        auth_token = token if token is not None else self._resolve_token()
        return {
            "requests": [
                {
                    "service": "ADMIN",
                    "requestid": str(self.request_id_start),
                    "command": "LOGIN",
                    "SchwabClientCustomerId": _streamer_info(
                        info,
                        "schwabClientCustomerId",
                        "schwab_client_customer_id",
                    ),
                    "SchwabClientCorrelId": _streamer_info(info, "schwabClientCorrelId", "schwab_client_correl_id"),
                    "parameters": {
                        "Authorization": auth_token,
                        "SchwabClientChannel": _streamer_info(info, "schwabClientChannel", "schwab_client_channel"),
                        "SchwabClientFunctionId": _streamer_info(
                            info,
                            "schwabClientFunctionId",
                            "schwab_client_function_id",
                        ),
                    },
                }
            ]
        }

    def _account_activity_request(self, info: dict[str, Any]) -> dict[str, Any]:
        return {
            "requests": [
                {
                    "service": "ACCT_ACTIVITY",
                    "requestid": self._next_request_id(),
                    "command": "SUBS",
                    "SchwabClientCustomerId": _streamer_info(
                        info,
                        "schwabClientCustomerId",
                        "schwab_client_customer_id",
                    ),
                    "SchwabClientCorrelId": _streamer_info(info, "schwabClientCorrelId", "schwab_client_correl_id"),
                    "parameters": {"keys": self.account_number, "fields": "0,1,2,3"},
                }
            ]
        }


def schwab_option_symbol(instrument: Instrument) -> str:
    """Schwab/OCC option symbol: root left-justified to 6 chars + YYMMDD + C/P + strike x 1000 (8 digits).

    Always 21 characters, e.g. "ORCL  260116P00022500" or "IBM   260819C00025000".
    """
    if not instrument.expiry or instrument.strike is None or not instrument.right:
        raise ValueError("Schwab option orders require either local_symbol or expiry/strike/right")
    root = instrument.symbol.strip().upper()
    if not 1 <= len(root) <= 6:
        raise ValueError(f"Option root must be 1-6 characters, got {root!r}")
    expiry = instrument.expiry.replace("-", "")
    if len(expiry) == 8:
        expiry = expiry[2:]
    right = instrument.right.value if hasattr(instrument.right, "value") else str(instrument.right).upper()[0]
    strike_int = int(round(instrument.strike * 1000))
    return f"{root:<6}{expiry}{right}{strike_int:08d}"


def parse_schwab_account_activity(event: dict[str, Any]) -> OrderUpdate | None:
    payload = event.get("3") or event.get(3) or event.get("MESSAGE_DATA") or event.get("messageData")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError:
            return None
    if not isinstance(payload, dict):
        return None

    order_id = str(payload.get("orderId") or payload.get("order_id") or "")
    if not order_id:
        return None
    status_text = str(payload.get("orderStatus") or payload.get("status") or "UNKNOWN").upper()
    status = SCHWAB_STATUS_MAP.get(status_text, OrderStatus.UNKNOWN)
    filled = _float(payload.get("filledQuantity"), 0)
    remaining = _float(payload.get("remainingQuantity"), 0)
    if not status.is_terminal and filled > 0 and remaining > 0:
        status = OrderStatus.PARTIALLY_FILLED
    return OrderUpdate(
        broker=BrokerName.SCHWAB,
        order_id=order_id,
        status=status,
        filled_quantity=filled,
        remaining_quantity=remaining,
        avg_fill_price=_extract_avg_price(payload),
        client_order_id=str(payload.get("tag") or payload.get("clientOrderId") or "") or None,
        raw=payload,
    )


def _iter_account_activity(message: dict[str, Any]) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for item in message.get("data", []):
        if item.get("service") != "ACCT_ACTIVITY":
            continue
        for content in item.get("content", []):
            events.append(content)
    return events


def _streamer_info(info: dict[str, Any], camel_key: str, snake_key: str) -> Any:
    if camel_key in info:
        return info[camel_key]
    return info[snake_key]


def _extract_avg_price(payload: dict[str, Any]) -> float | None:
    # Do NOT fall back to top-level "price": on Schwab order payloads "price"
    # is the order's limit price, not an execution fill price.
    for key in ("averageFillPrice", "avgFillPrice"):
        value = payload.get(key)
        if value not in (None, "", 0, 0.0):
            return _float(value, 0)
    activities = payload.get("orderActivityCollection") or []
    fills = []
    for activity in activities:
        for leg in activity.get("executionLegs", []) or []:
            raw_price = leg.get("price")
            qty = _float(leg.get("quantity"), 0)
            if raw_price not in (None, "") and qty > 0:
                fills.append((_float(raw_price, 0), qty))
    if not fills:
        return None
    total_qty = sum(qty for _, qty in fills)
    return sum(price * qty for price, qty in fills) / total_qty if total_qty else None


def _float(value: Any, default: float = 0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _schwab_time(value: datetime) -> str:
    """Schwab Trader API time format: yyyy-MM-dd'T'HH:mm:ss.SSSZ (UTC)."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
