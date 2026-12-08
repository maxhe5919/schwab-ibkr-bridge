from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import replace
from datetime import datetime
from typing import Any

from trade_engine.models import BrokerName, OrderRequest, OrderStatus, OrderUpdate, utc_now


class DryRunBook:
    """
    In-memory order book behind ``dry_run=True``.

    Orders are accepted, replaced and canceled locally and never filled.
    Nothing is sent to the broker, so a dry run is safe with no credentials.
    """

    def __init__(self, broker: BrokerName) -> None:
        self.broker = broker
        self._orders: dict[str, OrderUpdate] = {}
        self._next_id = 1

    def place(self, raw: Any = None, *, client_order_id: str | None = None) -> OrderUpdate:
        order_id = f"DRY-RUN-{self._next_id}"
        self._next_id += 1
        update = OrderUpdate(
            self.broker, order_id, OrderStatus.ACCEPTED, client_order_id=client_order_id, raw=raw
        )
        self._orders[order_id] = update
        return update

    def get(self, order_id: str) -> OrderUpdate:
        update = self._orders.get(str(order_id))
        if update is None:
            raise KeyError(f"unknown dry-run order id: {order_id}")
        return update

    def replace(self, order_id: str, raw: Any = None) -> OrderUpdate:
        """Modify in place: the order keeps its id, like an IBKR modify."""
        current = self.get(order_id)
        if current.status.is_terminal:
            return current
        update = replace(current, raw=raw, updated_at=utc_now())
        self._orders[current.order_id] = update
        return update

    def cancel(self, order_id: str) -> OrderUpdate:
        current = self.get(order_id)
        if current.status.is_terminal:
            return current
        update = replace(current, status=OrderStatus.CANCELED, updated_at=utc_now())
        self._orders[current.order_id] = update
        return update


class BrokerExecutor(ABC):
    @abstractmethod
    async def connect(self) -> None:
        raise NotImplementedError

    @abstractmethod
    async def disconnect(self) -> None:
        raise NotImplementedError

    @abstractmethod
    async def place_order(
        self,
        request: OrderRequest,
        *,
        wait: bool = False,
        timeout: float | None = None,
    ) -> OrderUpdate:
        raise NotImplementedError

    @abstractmethod
    async def cancel_order(self, order_id: str) -> OrderUpdate:
        raise NotImplementedError

    @abstractmethod
    async def replace_order(self, order_id: str, request: OrderRequest) -> OrderUpdate:
        raise NotImplementedError

    @abstractmethod
    async def get_order(self, order_id: str) -> OrderUpdate:
        raise NotImplementedError

    @abstractmethod
    async def wait_for_order(self, order_id: str, *, timeout: float | None = None) -> OrderUpdate:
        raise NotImplementedError

    async def find_order(
        self,
        request: OrderRequest,
        *,
        placed_after: datetime,
        exclude_order_ids: set[str] | None = None,
    ) -> OrderUpdate | None:
        """
        Optional capability: locate an order whose place response was lost
        (timeout/transport error after the broker may have accepted it).

        Brokers that can list recent orders override this and match on
        instrument/instruction/quantity/price/entered-time. Returns the
        matching OrderUpdate, or None if no plausible match exists. The
        default (None) tells the OMS to keep the order UNKNOWN and retry.
        """
        return None
