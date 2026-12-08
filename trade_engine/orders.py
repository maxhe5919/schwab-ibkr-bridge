from __future__ import annotations

from decimal import Decimal, ROUND_DOWN

from trade_engine.models import (
    AssetType,
    Instrument,
    OrderRequest,
    OrderType,
    RiskBracket,
    TimeInForce,
    TradeInstruction,
)


OPTION_TO_SCHWAB = {
    TradeInstruction.BTO: "BUY_TO_OPEN",
    TradeInstruction.BTC: "BUY_TO_CLOSE",
    TradeInstruction.STO: "SELL_TO_OPEN",
    TradeInstruction.STC: "SELL_TO_CLOSE",
}

EQUITY_TO_SCHWAB = {
    TradeInstruction.BTO: "BUY",
    TradeInstruction.BTC: "BUY_TO_COVER",
    TradeInstruction.STO: "SELL_SHORT",
    TradeInstruction.STC: "SELL",
    TradeInstruction.BUY: "BUY",
    TradeInstruction.SELL: "SELL",
    TradeInstruction.SELL_SHORT: "SELL_SHORT",
    TradeInstruction.BUY_TO_COVER: "BUY_TO_COVER",
}


def ibkr_action(instruction: TradeInstruction) -> str:
    if instruction in {TradeInstruction.BTO, TradeInstruction.BTC, TradeInstruction.BUY, TradeInstruction.BUY_TO_COVER}:
        return "BUY"
    if instruction in {TradeInstruction.STO, TradeInstruction.STC, TradeInstruction.SELL, TradeInstruction.SELL_SHORT}:
        return "SELL"
    raise ValueError(f"unsupported trade instruction: {instruction}")


def schwab_instruction(instrument: Instrument, instruction: TradeInstruction) -> str:
    if instrument.asset_type == AssetType.OPTION:
        if instruction not in OPTION_TO_SCHWAB:
            raise ValueError("options require BTO, BTC, STO, or STC")
        return OPTION_TO_SCHWAB[instruction]
    return EQUITY_TO_SCHWAB[instruction]


def opposite_closing_instruction(request: OrderRequest) -> TradeInstruction:
    if request.instrument.asset_type == AssetType.OPTION:
        if request.instruction == TradeInstruction.BTO:
            return TradeInstruction.STC
        if request.instruction == TradeInstruction.STO:
            return TradeInstruction.BTC
        raise ValueError("brackets are only supported for opening option orders")

    if request.instruction in {TradeInstruction.BTO, TradeInstruction.BUY}:
        return TradeInstruction.SELL
    if request.instruction in {TradeInstruction.STO, TradeInstruction.SELL_SHORT}:
        return TradeInstruction.BUY_TO_COVER
    raise ValueError("brackets are only supported for opening equity orders")


def equity_order(
    symbol: str,
    instruction: TradeInstruction | str,
    quantity: int,
    *,
    order_type: OrderType | str = OrderType.MARKET,
    limit_price: float | None = None,
    stop_price: float | None = None,
    time_in_force: TimeInForce | str = TimeInForce.DAY,
    bracket: RiskBracket | None = None,
) -> OrderRequest:
    return OrderRequest(
        instrument=Instrument.equity(symbol),
        instruction=TradeInstruction(instruction),
        quantity=quantity,
        order_type=OrderType(order_type),
        limit_price=limit_price,
        stop_price=stop_price,
        time_in_force=TimeInForce(time_in_force),
        bracket=bracket,
    )


def option_order(
    symbol: str,
    expiry: str,
    strike: float,
    right: str,
    instruction: TradeInstruction | str,
    quantity: int,
    *,
    order_type: OrderType | str = OrderType.MARKET,
    limit_price: float | None = None,
    stop_price: float | None = None,
    time_in_force: TimeInForce | str = TimeInForce.DAY,
    local_symbol: str | None = None,
    bracket: RiskBracket | None = None,
) -> OrderRequest:
    return OrderRequest(
        instrument=Instrument.option(symbol, expiry, strike, right, local_symbol=local_symbol),
        instruction=TradeInstruction(instruction),
        quantity=quantity,
        order_type=OrderType(order_type),
        limit_price=limit_price,
        stop_price=stop_price,
        time_in_force=TimeInForce(time_in_force),
        bracket=bracket,
    )


def schwab_price(value: float | str) -> str:
    """Schwab expects prices as strings; truncate to common Schwab precision."""

    dec = Decimal(str(value))
    quantum = Decimal("0.0001") if abs(dec) < Decimal("1") else Decimal("0.01")
    return str(dec.quantize(quantum, rounding=ROUND_DOWN))
