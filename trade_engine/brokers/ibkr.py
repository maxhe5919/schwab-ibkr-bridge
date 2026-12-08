from __future__ import annotations

import asyncio
from typing import Any

from trade_engine.brokers.base import BrokerExecutor, DryRunBook
from trade_engine.models import (
    AssetType,
    BrokerName,
    Instrument,
    OrderRequest,
    OrderStatus,
    OrderType,
    OrderUpdate,
    TimeInForce,
    TradeInstruction,
)
from trade_engine.orders import ibkr_action, opposite_closing_instruction


IBKR_STATUS_MAP = {
    "PendingSubmit": OrderStatus.PENDING,
    "PendingCancel": OrderStatus.PENDING_CANCEL,
    "PreSubmitted": OrderStatus.ACCEPTED,
    "Submitted": OrderStatus.WORKING,
    "ApiPending": OrderStatus.PENDING,
    "ApiCancelled": OrderStatus.CANCELED,
    "Cancelled": OrderStatus.CANCELED,
    "Filled": OrderStatus.FILLED,
    "Inactive": OrderStatus.REJECTED,
}

TIF_TO_IBKR = {
    TimeInForce.DAY: "DAY",
    TimeInForce.GTC: "GTC",
    TimeInForce.IOC: "IOC",
    TimeInForce.FOK: "FOK",
}


class IBKRExecutor(BrokerExecutor):
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 7497,
        client_id: int = 11,
        *,
        account: str | None = None,
        dry_run: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.client_id = client_id
        self.account = account
        self.dry_run = dry_run
        self._dry = DryRunBook(BrokerName.IBKR)
        self.ib: Any | None = None
        self._contract_cache: dict[Instrument, Any] = {}
        self._trades: dict[str, Any] = {}
        self._contracts_by_order_id: dict[str, Any] = {}

    async def connect(self) -> None:
        if self.dry_run:
            return
        try:
            from ib_insync import IB
        except ImportError as exc:
            raise RuntimeError("ib_insync is required for IBKR execution. Install requirements.txt.") from exc
        self.ib = IB()
        await self.ib.connectAsync(self.host, self.port, clientId=self.client_id)

    async def disconnect(self) -> None:
        if self.ib is not None and self.ib.isConnected():
            self.ib.disconnect()

    async def place_order(
        self,
        request: OrderRequest,
        *,
        wait: bool = False,
        timeout: float | None = None,
    ) -> OrderUpdate:
        if self.dry_run:
            return self._dry.place(request, client_order_id=request.client_order_id)
        ib = self._require_ib()
        contract = await self._qualified_contract(request.instrument)
        order = self._to_ib_order(request)

        if request.bracket:
            update = await self._place_bracket(contract, order, request)
        else:
            trade = ib.placeOrder(contract, order)
            update = self._remember_trade(trade, contract)

        if wait:
            return await self.wait_for_order(update.order_id, timeout=timeout)
        return update

    async def cancel_order(self, order_id: str) -> OrderUpdate:
        if self.dry_run:
            return self._dry.cancel(order_id)
        ib = self._require_ib()
        trade = self._trades.get(str(order_id))
        if trade is None:
            raise KeyError(f"unknown IBKR order id: {order_id}")
        current = self._trade_update(trade)
        if current.status.is_terminal:
            return current
        ib.cancelOrder(trade.order)
        return await self.wait_for_order(order_id, timeout=5)

    async def replace_order(self, order_id: str, request: OrderRequest) -> OrderUpdate:
        if self.dry_run:
            return self._dry.replace(order_id, request)
        ib = self._require_ib()
        trade = self._trades.get(str(order_id))
        if trade is None:
            raise KeyError(f"unknown IBKR order id: {order_id}")

        current = self._trade_update(trade)
        if current.status.is_terminal:
            return current

        contract = self._contracts_by_order_id[str(order_id)]
        new_order = self._to_ib_order(request)
        new_order.orderId = trade.order.orderId
        new_order.permId = getattr(trade.order, "permId", 0)
        replacement = ib.placeOrder(contract, new_order)
        return self._remember_trade(replacement, contract)

    async def get_order(self, order_id: str) -> OrderUpdate:
        if self.dry_run:
            return self._dry.get(order_id)
        trade = self._trades.get(str(order_id))
        if trade is None:
            raise KeyError(f"unknown IBKR order id: {order_id}")
        return self._trade_update(trade)

    async def wait_for_order(self, order_id: str, *, timeout: float | None = None) -> OrderUpdate:
        if self.dry_run:
            return self._dry.get(order_id)
        trade = self._trades.get(str(order_id))
        if trade is None:
            raise KeyError(f"unknown IBKR order id: {order_id}")

        start = asyncio.get_running_loop().time()
        while True:
            update = self._trade_update(trade)
            if update.status.is_terminal:
                return update
            if timeout is not None and asyncio.get_running_loop().time() - start >= timeout:
                return update
            await asyncio.sleep(0.05)

    async def _qualified_contract(self, instrument: Instrument) -> Any:
        if instrument in self._contract_cache:
            return self._contract_cache[instrument]

        ib = self._require_ib()
        contract = self._to_contract(instrument)
        qualified = await ib.qualifyContractsAsync(contract)
        if not qualified:
            raise ValueError(f"IBKR could not qualify contract: {instrument}")
        self._contract_cache[instrument] = qualified[0]
        return qualified[0]

    def _to_contract(self, instrument: Instrument) -> Any:
        try:
            from ib_insync import Option, Stock
        except ImportError as exc:
            raise RuntimeError("ib_insync is required for IBKR execution. Install requirements.txt.") from exc

        if instrument.asset_type == AssetType.EQUITY:
            return Stock(instrument.symbol, instrument.exchange, instrument.currency)

        if not instrument.expiry or instrument.strike is None or not instrument.right:
            raise ValueError("IBKR option orders require expiry, strike, and right")
        return Option(
            instrument.symbol,
            instrument.expiry,
            instrument.strike,
            _right_value(instrument.right),
            instrument.exchange,
            currency=instrument.currency,
            multiplier=instrument.multiplier or "",
            localSymbol=instrument.local_symbol or "",
        )

    def _to_ib_order(self, request: OrderRequest) -> Any:
        try:
            from ib_insync import Order
        except ImportError as exc:
            raise RuntimeError("ib_insync is required for IBKR execution. Install requirements.txt.") from exc

        order_type = {
            OrderType.MARKET: "MKT",
            OrderType.LIMIT: "LMT",
            OrderType.STOP: "STP",
            OrderType.STOP_LIMIT: "STP LMT",
        }[request.order_type]

        order = Order(
            action=ibkr_action(request.instruction),
            totalQuantity=request.quantity,
            orderType=order_type,
            tif=TIF_TO_IBKR[request.time_in_force],
            outsideRth=request.allow_outside_rth,
        )
        if self.account:
            order.account = self.account
        if request.limit_price is not None:
            order.lmtPrice = request.limit_price
        if request.stop_price is not None:
            order.auxPrice = request.stop_price
        if request.client_order_id:
            order.orderRef = request.client_order_id
        if request.instrument.asset_type == AssetType.OPTION:
            if request.instruction in {TradeInstruction.BTO, TradeInstruction.STO}:
                order.openClose = "O"
            elif request.instruction in {TradeInstruction.BTC, TradeInstruction.STC}:
                order.openClose = "C"
        return order

    async def _place_bracket(self, contract: Any, parent_order: Any, request: OrderRequest) -> OrderUpdate:
        ib = self._require_ib()
        if request.bracket is None:
            raise ValueError("missing bracket")
        if request.is_closing:
            raise ValueError("brackets are only supported for opening orders")

        parent_order.transmit = False
        parent_trade = ib.placeOrder(contract, parent_order)
        parent_id = parent_trade.order.orderId
        exit_instruction = opposite_closing_instruction(request)

        child_orders = []
        if request.bracket.has_take_profit():
            take_profit_request = OrderRequest(
                instrument=request.instrument,
                instruction=exit_instruction,
                quantity=request.quantity,
                order_type=OrderType.LIMIT,
                limit_price=request.bracket.take_profit_limit,
                time_in_force=request.time_in_force,
                allow_outside_rth=request.allow_outside_rth,
            )
            take_profit = self._to_ib_order(take_profit_request)
            take_profit.parentId = parent_id
            take_profit.transmit = False
            child_orders.append(take_profit)

        if request.bracket.has_stop():
            stop_type = OrderType.STOP_LIMIT if request.bracket.stop_loss_limit is not None else OrderType.STOP
            stop_request = OrderRequest(
                instrument=request.instrument,
                instruction=exit_instruction,
                quantity=request.quantity,
                order_type=stop_type,
                stop_price=request.bracket.stop_loss_stop,
                limit_price=request.bracket.stop_loss_limit,
                time_in_force=request.time_in_force,
                allow_outside_rth=request.allow_outside_rth,
            )
            stop_order = self._to_ib_order(stop_request)
            stop_order.parentId = parent_id
            child_orders.append(stop_order)

        if not child_orders:
            raise ValueError("bracket must include take_profit_limit or stop_loss_stop")

        child_orders[-1].transmit = True
        if len(child_orders) > 1:
            oca_group = f"BRACKET_{parent_id}"
            for child in child_orders:
                child.ocaGroup = oca_group
                child.ocaType = 1
        for child in child_orders:
            ib.placeOrder(contract, child)

        return self._remember_trade(parent_trade, contract)

    def _remember_trade(self, trade: Any, contract: Any) -> OrderUpdate:
        order_id = str(trade.order.orderId)
        self._trades[order_id] = trade
        self._contracts_by_order_id[order_id] = contract
        return self._trade_update(trade)

    def _trade_update(self, trade: Any) -> OrderUpdate:
        status = getattr(trade.orderStatus, "status", "UNKNOWN")
        mapped = IBKR_STATUS_MAP.get(status, OrderStatus.UNKNOWN)
        filled = float(getattr(trade.orderStatus, "filled", 0) or 0)
        remaining = float(getattr(trade.orderStatus, "remaining", 0) or 0)
        if not mapped.is_terminal and filled > 0 and remaining > 0:
            mapped = OrderStatus.PARTIALLY_FILLED
        avg = getattr(trade.orderStatus, "avgFillPrice", None)
        return OrderUpdate(
            broker=BrokerName.IBKR,
            order_id=str(trade.order.orderId),
            status=mapped,
            filled_quantity=filled,
            remaining_quantity=remaining,
            avg_fill_price=float(avg) if avg not in (None, 0) else None,
            raw=trade,
        )

    def _require_ib(self) -> Any:
        if self.ib is None:
            raise RuntimeError("IBKRExecutor is not connected")
        return self.ib


def _right_value(value: Any) -> str:
    return value.value if hasattr(value, "value") else str(value).upper()[0]
