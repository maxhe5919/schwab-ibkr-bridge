from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class BrokerName(str, Enum):
    IBKR = "IBKR"
    SCHWAB = "SCHWAB"


class AssetType(str, Enum):
    EQUITY = "EQUITY"
    OPTION = "OPTION"


class OptionRight(str, Enum):
    CALL = "C"
    PUT = "P"


class TradeInstruction(str, Enum):
    BTO = "BTO"
    BTC = "BTC"
    STO = "STO"
    STC = "STC"
    BUY = "BUY"
    SELL = "SELL"
    SELL_SHORT = "SELL_SHORT"
    BUY_TO_COVER = "BUY_TO_COVER"


class OrderType(str, Enum):
    MARKET = "MARKET"
    LIMIT = "LIMIT"
    STOP = "STOP"
    STOP_LIMIT = "STOP_LIMIT"


class TimeInForce(str, Enum):
    DAY = "DAY"
    GTC = "GOOD_TILL_CANCEL"
    IOC = "IMMEDIATE_OR_CANCEL"
    FOK = "FILL_OR_KILL"


class OrderStatus(str, Enum):
    PENDING = "PENDING"
    NEW = "NEW"
    ACCEPTED = "ACCEPTED"
    WORKING = "WORKING"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    PENDING_CANCEL = "PENDING_CANCEL"
    CANCELED = "CANCELED"
    PENDING_REPLACE = "PENDING_REPLACE"
    REPLACED = "REPLACED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    UNKNOWN = "UNKNOWN"

    @property
    def is_terminal(self) -> bool:
        return self in {
            OrderStatus.FILLED,
            OrderStatus.CANCELED,
            OrderStatus.REJECTED,
            OrderStatus.EXPIRED,
        }

    @property
    def is_active(self) -> bool:
        """True if order is alive on the broker side and can still mutate.

        Excludes terminal states AND PENDING (pre-submit) AND UNKNOWN.
        """
        return self in {
            OrderStatus.NEW,
            OrderStatus.ACCEPTED,
            OrderStatus.WORKING,
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.PENDING_CANCEL,
            OrderStatus.PENDING_REPLACE,
            OrderStatus.REPLACED,
        }


@dataclass(frozen=True, slots=True)
class Instrument:
    asset_type: AssetType
    symbol: str
    exchange: str = "SMART"
    currency: str = "USD"
    expiry: str | None = None
    strike: float | None = None
    right: OptionRight | str | None = None
    multiplier: str | None = None
    local_symbol: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "asset_type", AssetType(self.asset_type))
        object.__setattr__(self, "symbol", self.symbol.upper())
        if self.right is not None:
            right_value = self.right.value if isinstance(self.right, OptionRight) else str(self.right).upper()[0]
            object.__setattr__(self, "right", right_value)

    @classmethod
    def equity(cls, symbol: str, exchange: str = "SMART", currency: str = "USD") -> "Instrument":
        return cls(asset_type=AssetType.EQUITY, symbol=symbol.upper(), exchange=exchange, currency=currency)

    @classmethod
    def option(
        cls,
        symbol: str,
        expiry: str,
        strike: float,
        right: OptionRight | str,
        exchange: str = "SMART",
        currency: str = "USD",
        local_symbol: str | None = None,
    ) -> "Instrument":
        right_value = right.value if isinstance(right, OptionRight) else str(right).upper()[0]
        return cls(
            asset_type=AssetType.OPTION,
            symbol=symbol.upper(),
            exchange=exchange,
            currency=currency,
            expiry=expiry,
            strike=strike,
            right=right_value,
            local_symbol=local_symbol,
        )


@dataclass(frozen=True, slots=True)
class RiskBracket:
    """Optional OCO exit instructions attached after an entry order fills."""

    take_profit_limit: float | None = None
    stop_loss_stop: float | None = None
    stop_loss_limit: float | None = None

    def has_take_profit(self) -> bool:
        return self.take_profit_limit is not None

    def has_stop(self) -> bool:
        return self.stop_loss_stop is not None


@dataclass(frozen=True, slots=True)
class OrderRequest:
    instrument: Instrument
    instruction: TradeInstruction
    quantity: int
    order_type: OrderType = OrderType.MARKET
    limit_price: float | None = None
    stop_price: float | None = None
    time_in_force: TimeInForce = TimeInForce.DAY
    session: str = "NORMAL"
    bracket: RiskBracket | None = None
    client_order_id: str | None = None
    allow_outside_rth: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "instruction", TradeInstruction(self.instruction))
        object.__setattr__(self, "order_type", OrderType(self.order_type))
        object.__setattr__(self, "time_in_force", TimeInForce(self.time_in_force))
        if self.quantity <= 0:
            raise ValueError("quantity must be positive")
        if self.order_type == OrderType.LIMIT and self.limit_price is None:
            raise ValueError("limit_price is required for LIMIT orders")
        if self.order_type == OrderType.STOP and self.stop_price is None:
            raise ValueError("stop_price is required for STOP orders")
        if self.order_type == OrderType.STOP_LIMIT and (self.stop_price is None or self.limit_price is None):
            raise ValueError("stop_price and limit_price are required for STOP_LIMIT orders")

    @property
    def is_closing(self) -> bool:
        if self.instrument.asset_type == AssetType.OPTION:
            return self.instruction in {TradeInstruction.BTC, TradeInstruction.STC}
        return self.instruction in {
            TradeInstruction.SELL,
            TradeInstruction.BUY_TO_COVER,
            TradeInstruction.BTC,
            TradeInstruction.STC,
        }


@dataclass(slots=True)
class OrderUpdate:
    broker: BrokerName
    order_id: str
    status: OrderStatus
    filled_quantity: float = 0
    remaining_quantity: float = 0
    avg_fill_price: float | None = None
    parent_order_id: str | None = None
    # OMS-visible client_order_id (set by adapters when known, else None).
    # The OMS resolves this via its broker_order_id -> client_order_id map
    # when it's None.
    client_order_id: str | None = None
    message: str | None = None
    raw: Any = None
    updated_at: datetime = field(default_factory=utc_now)


@dataclass(frozen=True, slots=True)
class DepthLevel:
    price: float
    size: float
    market_maker: str | None = None


@dataclass(frozen=True, slots=True)
class TradePrint:
    """Single real-time trade print from the market-data feed.

    bid/ask (+sizes) are the NBBO at print time when the feed subscribes the
    tick-by-tick BidAsk stream - quote-accurate aggressor classification and
    hidden-order detection depend on them. None when the stream is off.

    conditions is the raw SIP sale-condition string IBKR sends with the print
    (tick-by-tick specialConditions, e.g. ' F I' = intermarket sweep, odd
    lot) - the same format reqHistoricalTicks gives the gap repairs. Empty
    when the feed sends none."""

    symbol: str
    price: float
    size: float
    ts_utc: datetime = field(default_factory=utc_now)
    exchange: str | None = None
    source: str = "IBKR"
    bid: float | None = None
    ask: float | None = None
    bid_size: float | None = None
    ask_size: float | None = None
    conditions: str = ""


@dataclass(frozen=True, slots=True)
class BookSnapshot:
    symbol: str
    bids: tuple[DepthLevel, ...]
    asks: tuple[DepthLevel, ...]
    ts_utc: datetime = field(default_factory=utc_now)
    source: str = "IBKR"

    @property
    def best_bid(self) -> DepthLevel | None:
        return self.bids[0] if self.bids else None

    @property
    def best_ask(self) -> DepthLevel | None:
        return self.asks[0] if self.asks else None

    @property
    def mid(self) -> float | None:
        if not self.best_bid or not self.best_ask:
            return None
        return (self.best_bid.price + self.best_ask.price) / 2

    @property
    def spread(self) -> float | None:
        if not self.best_bid or not self.best_ask:
            return None
        return self.best_ask.price - self.best_bid.price

    def imbalance(self, levels: int = 5) -> float | None:
        bid_size = sum(level.size for level in self.bids[:levels])
        ask_size = sum(level.size for level in self.asks[:levels])
        total = bid_size + ask_size
        if total <= 0:
            return None
        return (bid_size - ask_size) / total


# =============================================================================
# Race-aware OMS primitives used by the single-flight controller.
#
# The Order Manager (execution/order_manager.py) owns mutation of
# `ManagedOrderState`. Callers and brokers MUST NOT mutate these directly.
# =============================================================================


class OrderPriority(str, Enum):
    """
    Priority on the rate-limited submission queue. Lower numeric = sent first.

    Cancels always win because they reduce risk. Closing > opening because
    closing limits downside under rate-limit pressure. Modify sits between.
    """

    CANCEL = "CANCEL"
    CLOSE = "CLOSE"
    MODIFY = "MODIFY"
    OPEN = "OPEN"

    @property
    def numeric(self) -> int:
        return {"CANCEL": 0, "CLOSE": 1, "MODIFY": 2, "OPEN": 3}[self.value]


@dataclass(slots=True)
class Fill:
    """Single execution event reported by the broker stream."""

    fill_id: str
    quantity: float
    price: float
    timestamp: datetime = field(default_factory=utc_now)
    venue: str | None = None


@dataclass(slots=True)
class ManagedOrderState:
    """
    Single-flight controller state for one logical order.

    Lifecycle invariants enforced by OrderManager:
      1. Exactly one in-flight broker mutation at a time per ManagedOrderState.
      2. `acked_status` is updated only from broker stream events (truth).
         REST responses are advisory and may be overridden by later stream events.
      3. The caller changes `desired_*` fields through the OrderManager API;
         the worker reconciles asynchronously. The caller NEVER awaits a
         broker call.
      4. Once `acked_status.is_terminal`, no further mutations are dispatched
         and any pending desired_* changes are silently discarded.
    """

    client_order_id: str
    request: OrderRequest

    # --- Truth state (from broker stream) -----------------------------------
    broker_order_id: str | None = None
    parent_broker_order_id: str | None = None        # for bracket children
    acked_status: OrderStatus = OrderStatus.PENDING
    filled_quantity: float = 0.0
    avg_fill_price: float | None = None
    fills: list[Fill] = field(default_factory=list)
    last_broker_event_at: datetime | None = None

    # --- Desired state (from the caller) ------------------------------------
    desired_limit_price: float | None = None
    desired_stop_price: float | None = None
    desired_quantity: int | None = None
    desired_cancel: bool = False
    # Monotonic version counter — incremented every time the caller mutates
    # desired_*. Worker compares this against the version that was in-flight
    # to know whether a follow-up reconciliation is needed.
    desired_version: int = 0
    in_flight_version: int | None = None             # version that triggered the current in-flight call
    # Set when a modify for this desired_version was definitively rejected by
    # the broker (4xx). The worker stops retrying that exact intent; any new
    # caller mutation bumps desired_version and re-enables reconciliation.
    failed_desired_version: int | None = None

    # --- In-flight mutation tracking ----------------------------------------
    inflight_intent_id: str | None = None            # uuid of the currently submitting broker call
    inflight_started_at: datetime | None = None
    inflight_kind: str | None = None                 # "PLACE" | "REPLACE" | "CANCEL" | "CANCEL_THEN_PLACE"

    # --- Lifecycle bookkeeping ----------------------------------------------
    created_at: datetime = field(default_factory=utc_now)
    last_watchdog_at: datetime | None = None         # for post-modify GET watchdog

    @property
    def remaining_quantity(self) -> float:
        return max(0.0, float(self.request.quantity) - float(self.filled_quantity))

    @property
    def has_inflight(self) -> bool:
        return self.inflight_intent_id is not None

    @property
    def is_terminal(self) -> bool:
        return self.acked_status.is_terminal


@dataclass(slots=True)
class ClosingOnlyState:
    """Observable: True when daily submission counter has crossed the
    opening threshold (3900) and only closing orders may be submitted."""

    closing_only: bool = False
    reason: str | None = None
    crossed_at: datetime | None = None
