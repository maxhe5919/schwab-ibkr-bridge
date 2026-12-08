from __future__ import annotations

from trade_engine.models import BookSnapshot, DepthLevel


class OrderBook:
    def __init__(self, symbol: str, *, source: str = "IBKR") -> None:
        self.symbol = symbol
        self.source = source
        self.bids: list[DepthLevel] = []
        self.asks: list[DepthLevel] = []

    def clear(self) -> None:
        self.bids.clear()
        self.asks.clear()

    def apply_update(
        self,
        *,
        position: int,
        operation: int,
        side: int,
        price: float,
        size: float,
        market_maker: str | None = None,
    ) -> BookSnapshot:
        levels = self.asks if side == 0 else self.bids
        level = DepthLevel(price=float(price), size=float(size), market_maker=market_maker)

        if operation == 0:
            levels.insert(position, level)
        elif operation == 1:
            if position < len(levels):
                levels[position] = level
            else:
                levels.append(level)
        elif operation == 2:
            if position < len(levels):
                levels.pop(position)
        else:
            raise ValueError(f"unknown depth operation: {operation}")

        return self.snapshot()

    def replace(self, *, bids: list[DepthLevel], asks: list[DepthLevel]) -> BookSnapshot:
        self.bids = bids
        self.asks = asks
        return self.snapshot()

    def snapshot(self) -> BookSnapshot:
        return BookSnapshot(self.symbol, tuple(self.bids), tuple(self.asks), source=self.source)
