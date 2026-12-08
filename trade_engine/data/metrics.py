"""
Live Level II metrics, keyed by symbol.

- Cumulative volume delta (CVD): every trade print is classified as buyer or
  seller initiated, preferring the NBBO attached to the print, then the live
  book, then the tick rule.
- Order book imbalance: raw top-N size imbalance plus a half-life weighted
  version that discounts levels far from the touch.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum

from trade_engine.models import BookSnapshot, DepthLevel, TradePrint, utc_now


class AggressorSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"
    UNKNOWN = "UNKNOWN"

    @property
    def sign(self) -> int:
        if self == AggressorSide.BUY:
            return 1
        if self == AggressorSide.SELL:
            return -1
        return 0


@dataclass(frozen=True, slots=True)
class ClassifiedTrade:
    trade: TradePrint
    side: AggressorSide
    signed_volume: float
    reason: str


@dataclass(frozen=True, slots=True)
class CVDState:
    symbol: str
    cumulative_delta: float = 0.0
    buy_volume: float = 0.0
    sell_volume: float = 0.0
    total_volume: float = 0.0
    last_trade_price: float | None = None
    last_side: AggressorSide = AggressorSide.UNKNOWN
    last_updated_utc: datetime = field(default_factory=utc_now)


@dataclass(frozen=True, slots=True)
class OrderBookImbalance:
    symbol: str
    levels_used: int
    bid_volume: float
    ask_volume: float
    volume_imbalance: float | None
    weighted_bid_volume: float
    weighted_ask_volume: float
    weighted_imbalance: float | None
    half_life_distance: float | None = None


@dataclass(frozen=True, slots=True)
class L2MetricsSnapshot:
    symbol: str
    book: BookSnapshot
    imbalance: OrderBookImbalance
    cvd: CVDState | None = None


class CVDTracker:
    """Stateful cumulative volume delta from real-time trade prints.

    Classification uses the live book first:
    - price >= best ask -> buyer initiated
    - price <= best bid -> seller initiated
    - inside spread -> tick rule fallback
    """

    def __init__(self) -> None:
        self._states: dict[str, CVDState] = {}

    def reset(self, symbol: str | None = None) -> None:
        if symbol is None:
            self._states.clear()
        else:
            self._states.pop(symbol.upper(), None)

    def state(self, symbol: str) -> CVDState:
        symbol = symbol.upper()
        return self._states.get(symbol) or CVDState(symbol=symbol)

    def classify(self, trade: TradePrint, book: BookSnapshot | None = None) -> ClassifiedTrade:
        symbol = trade.symbol.upper()
        prior = self.state(symbol)
        side = AggressorSide.UNKNOWN
        reason = "unknown"

        # Prefer the NBBO attached to the print (tick-by-tick BidAsk stream,
        # exact at execution time) over the conflated L2 book.
        bid = getattr(trade, "bid", None)
        ask = getattr(trade, "ask", None)
        if (bid is None or ask is None) and book is not None:
            bid = book.best_bid.price if book.best_bid else None
            ask = book.best_ask.price if book.best_ask else None

        if bid is not None and ask is not None:
            if trade.price >= ask:
                side = AggressorSide.BUY
                reason = "at_or_above_ask"
            elif trade.price <= bid:
                side = AggressorSide.SELL
                reason = "at_or_below_bid"
            else:
                mid = 0.5 * (bid + ask)
                if trade.price > mid:
                    side = AggressorSide.BUY
                    reason = "above_mid"
                elif trade.price < mid:
                    side = AggressorSide.SELL
                    reason = "below_mid"

        if side == AggressorSide.UNKNOWN and prior.last_trade_price is not None:
            if trade.price > prior.last_trade_price:
                side = AggressorSide.BUY
                reason = "tick_rule_up"
            elif trade.price < prior.last_trade_price:
                side = AggressorSide.SELL
                reason = "tick_rule_down"
            elif prior.last_side != AggressorSide.UNKNOWN:
                side = prior.last_side
                reason = "tick_rule_same_price"

        return ClassifiedTrade(
            trade=trade,
            side=side,
            signed_volume=trade.size * side.sign,
            reason=reason,
        )

    def update(self, trade: TradePrint, book: BookSnapshot | None = None) -> CVDState:
        symbol = trade.symbol.upper()
        prior = self.state(symbol)
        classified = self.classify(trade, book)
        buy_volume = prior.buy_volume
        sell_volume = prior.sell_volume

        if classified.side == AggressorSide.BUY:
            buy_volume += trade.size
        elif classified.side == AggressorSide.SELL:
            sell_volume += trade.size

        state = CVDState(
            symbol=symbol,
            cumulative_delta=prior.cumulative_delta + classified.signed_volume,
            buy_volume=buy_volume,
            sell_volume=sell_volume,
            total_volume=prior.total_volume + trade.size,
            last_trade_price=trade.price,
            last_side=classified.side if classified.side != AggressorSide.UNKNOWN else prior.last_side,
            last_updated_utc=trade.ts_utc,
        )
        self._states[symbol] = state
        return state


class LiveL2Metrics:
    """Live metric state keyed by symbol."""

    def __init__(
        self,
        *,
        levels: int = 5,
        half_life_distance: float | None = None,
        tick_size: float | None = None,
    ) -> None:
        self.levels = levels
        self.half_life_distance = half_life_distance
        self.tick_size = tick_size
        self.cvd = CVDTracker()
        self.latest_books: dict[str, BookSnapshot] = {}
        self.latest_imbalances: dict[str, OrderBookImbalance] = {}

    def update_book(self, snapshot: BookSnapshot) -> L2MetricsSnapshot:
        symbol = snapshot.symbol.upper()
        self.latest_books[symbol] = snapshot
        imbalance = compute_orderbook_imbalance(
            snapshot,
            levels=self.levels,
            half_life_distance=self.half_life_distance,
            tick_size=self.tick_size,
        )
        self.latest_imbalances[symbol] = imbalance
        return L2MetricsSnapshot(
            symbol=symbol,
            book=snapshot,
            imbalance=imbalance,
            cvd=self.cvd.state(symbol),
        )

    def update_trade(self, trade: TradePrint) -> CVDState:
        symbol = trade.symbol.upper()
        return self.cvd.update(trade, self.latest_books.get(symbol))

    def forget_symbol(self, symbol: str) -> None:
        """Drop all in-memory live metrics for a symbol that is no longer streamed."""
        symbol = symbol.upper()
        self.latest_books.pop(symbol, None)
        self.latest_imbalances.pop(symbol, None)
        self.cvd.reset(symbol)

    def snapshot(self, symbol: str) -> L2MetricsSnapshot | None:
        symbol = symbol.upper()
        book = self.latest_books.get(symbol)
        imbalance = self.latest_imbalances.get(symbol)
        if book is None or imbalance is None:
            return None
        return L2MetricsSnapshot(
            symbol=symbol,
            book=book,
            imbalance=imbalance,
            cvd=self.cvd.state(symbol),
        )


def compute_orderbook_imbalance(
    snapshot: BookSnapshot,
    *,
    levels: int = 5,
    half_life_distance: float | None = None,
    tick_size: float | None = None,
) -> OrderBookImbalance:
    if levels <= 0:
        raise ValueError("levels must be positive")
    bid_levels = snapshot.bids[:levels]
    ask_levels = snapshot.asks[:levels]
    bid_volume = sum(level.size for level in bid_levels)
    ask_volume = sum(level.size for level in ask_levels)
    weighted_bid = _weighted_volume(
        bid_levels,
        best_price=snapshot.best_bid.price if snapshot.best_bid else None,
        half_life_distance=half_life_distance,
        tick_size=tick_size,
    )
    weighted_ask = _weighted_volume(
        ask_levels,
        best_price=snapshot.best_ask.price if snapshot.best_ask else None,
        half_life_distance=half_life_distance,
        tick_size=tick_size,
    )
    return OrderBookImbalance(
        symbol=snapshot.symbol,
        levels_used=max(len(bid_levels), len(ask_levels)),
        bid_volume=bid_volume,
        ask_volume=ask_volume,
        volume_imbalance=_imbalance(bid_volume, ask_volume),
        weighted_bid_volume=weighted_bid,
        weighted_ask_volume=weighted_ask,
        weighted_imbalance=_imbalance(weighted_bid, weighted_ask),
        half_life_distance=half_life_distance,
    )


def _weighted_volume(
    levels: tuple[DepthLevel, ...],
    *,
    best_price: float | None,
    half_life_distance: float | None,
    tick_size: float | None,
) -> float:
    total = 0.0
    for index, level in enumerate(levels):
        total += level.size * _distance_weight(
            index=index,
            price=level.price,
            best_price=best_price,
            half_life_distance=half_life_distance,
            tick_size=tick_size,
        )
    return total


def _distance_weight(
    *,
    index: int,
    price: float,
    best_price: float | None,
    half_life_distance: float | None,
    tick_size: float | None,
) -> float:
    if half_life_distance is None:
        return 1.0
    if half_life_distance <= 0:
        raise ValueError("half_life_distance must be positive")
    if tick_size is not None and tick_size > 0 and best_price is not None:
        distance = abs(price - best_price) / tick_size
    else:
        distance = float(index)
    return math.exp(-math.log(2.0) * distance / half_life_distance)


def _imbalance(bid_value: float, ask_value: float) -> float | None:
    total = bid_value + ask_value
    if total <= 0:
        return None
    return (bid_value - ask_value) / total
