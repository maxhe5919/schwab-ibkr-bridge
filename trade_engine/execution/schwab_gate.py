"""
Schwab unified rate gate.

Composes three constraints into a single async acquire():

    1. Daily submission counter (JSON-persisted) — already in SchwabSubmissionCounter.
       Hard cap 3950; opening cutoff 3900 (after this, only closing orders).
    2. Per-minute token bucket — Schwab Trader API caps PUT/POST/DELETE to
       up to 120/minute per account (configurable down to 0 by Schwab).
    3. Priority queue — CANCEL > CLOSE > MODIFY > OPEN.

This is the single chokepoint every Schwab mutation must pass through.
GET requests bypass this gate (they are unthrottled).

Design notes
------------
- The gate is *broker-aware* but *OMS-agnostic*: it does not know about
  individual orders. The OMS asks for a token; the gate decides when.
- `acquire_or_wait` blocks until a token is available OR the caller's
  deadline elapses (caller-supplied).
- `closing_only_observed` is set when the daily counter crosses the opening
  threshold, so the caller can stop generating new entries.
- The per-minute window is implemented as a rolling deque of timestamps,
  not a fixed-window bucket. This avoids the classic "burst at minute
  boundary" pitfall.
- Submissions are reserved BEFORE the broker call. If the broker call
  fails *before* hitting Schwab (network error), the OMS can call
  `release_failed()` to refund the daily counter (the per-minute window
  is intentionally NOT refunded — it represents intent-to-submit and
  protects against retry storms).
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Awaitable, Callable

from trade_engine.brokers.schwab import (
    SchwabSubmissionCounter,
    SchwabSubmissionLimitError,
)
from trade_engine.models import ClosingOnlyState, OrderPriority


@dataclass(order=True)
class _Waiter:
    """Internal heap entry. Tuple order: (priority_numeric, seq, future)."""

    priority: int
    seq: int
    future: asyncio.Future = field(compare=False)
    closing: bool = field(compare=False, default=False)
    label: str = field(compare=False, default="")


class SchwabRateGate:
    """
    Single acquire() interface that respects daily + per-minute + priority.

    Usage from SchwabExecutor (per call):

        gate = SchwabRateGate(counter, per_minute=120)
        await gate.acquire(
            priority=OrderPriority.OPEN,
            closing=request.is_closing,
            label="place_order",
        )
        # ...send POST...

    On controlled failure that did NOT consume a broker submission:
        gate.release_failed(reason="network_timeout_pre_send")
    """

    def __init__(
        self,
        counter: SchwabSubmissionCounter,
        *,
        per_minute: int = 120,
        closing_only_observer: Callable[[ClosingOnlyState], Awaitable[None] | None] | None = None,
    ) -> None:
        if per_minute <= 0:
            raise ValueError("per_minute must be > 0")
        self.counter = counter
        self.per_minute = per_minute
        self._window: deque[float] = deque()
        self._heap: list[_Waiter] = []
        self._seq = itertools.count()
        self._lock = asyncio.Lock()
        self._dispatcher_task: asyncio.Task[None] | None = None
        self._wake = asyncio.Event()
        self._closing_only_state = ClosingOnlyState()
        self._closing_only_observer = closing_only_observer
        self._last_refund: list[str] = []  # debug-only ring

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def closing_only(self) -> bool:
        return self._closing_only_state.closing_only

    @property
    def closing_only_state(self) -> ClosingOnlyState:
        return self._closing_only_state

    async def start(self) -> None:
        if self._dispatcher_task is None or self._dispatcher_task.done():
            self._dispatcher_task = asyncio.create_task(self._dispatcher_loop())

    async def stop(self) -> None:
        if self._dispatcher_task is not None:
            self._dispatcher_task.cancel()
            try:
                await self._dispatcher_task
            except (asyncio.CancelledError, Exception):
                pass
            self._dispatcher_task = None

    async def acquire(
        self,
        *,
        priority: OrderPriority,
        closing: bool,
        label: str = "",
        deadline_seconds: float | None = None,
    ) -> None:
        """
        Block until both daily and per-minute capacity are available, then
        reserve a slot in both. Raises SchwabSubmissionLimitError on hard
        threshold (daily 3950) or if a non-closing order would breach 3900.

        If `deadline_seconds` is provided and elapses before a token is
        acquired, raises asyncio.TimeoutError.
        """
        # Make sure the dispatcher is running.
        await self.start()

        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()
        waiter = _Waiter(
            priority=priority.numeric,
            seq=next(self._seq),
            future=future,
            closing=closing,
            label=label,
        )

        async with self._lock:
            heapq.heappush(self._heap, waiter)
            self._wake.set()

        try:
            if deadline_seconds is None:
                await future
            else:
                await asyncio.wait_for(future, timeout=deadline_seconds)
        except asyncio.TimeoutError:
            # Best-effort: remove from heap (it may already be picked up)
            async with self._lock:
                try:
                    self._heap.remove(waiter)
                    heapq.heapify(self._heap)
                except ValueError:
                    pass
            if not future.done():
                future.cancel()
            raise

    def release_failed(self, *, reason: str = "") -> None:
        """
        Refund a daily counter slot when a pre-send failure happens
        (e.g. network error before reaching Schwab). The per-minute
        window slot is intentionally NOT refunded to protect against
        retry storms hammering the broker.
        """
        # SchwabSubmissionCounter does not expose a decrement; we add it.
        # Use the internal lock path.
        with self.counter._lock:                # noqa: SLF001 — intentional
            state = self.counter._read_unlocked()  # noqa: SLF001
            if state.count > 0:
                from trade_engine.brokers.schwab import SubmissionCounterState
                refunded = SubmissionCounterState(day=state.day, count=state.count - 1)
                self.counter._write_unlocked(refunded)  # noqa: SLF001
                self._last_refund.append(reason)
                if len(self._last_refund) > 64:
                    self._last_refund.pop(0)
        self._update_closing_only_state()

    # ------------------------------------------------------------------
    # Dispatcher — single coroutine that releases waiters in priority order
    # as both daily and per-minute capacity become available.
    # ------------------------------------------------------------------

    async def _dispatcher_loop(self) -> None:
        try:
            while True:
                await self._wake.wait()
                # Drain as many waiters as we can serve right now.
                released_any = await self._try_release()
                if not released_any:
                    # Nothing released — either heap empty, or per-minute
                    # bucket exhausted. Decide what to wait on.
                    next_at = self._next_per_minute_slot_in()
                    if next_at is None:
                        # Heap empty — clear wake and idle.
                        async with self._lock:
                            if not self._heap:
                                self._wake.clear()
                    else:
                        # Sleep until the oldest entry exits the 60-second window,
                        # but wake early if a higher-priority waiter joins.
                        self._wake.clear()
                        try:
                            await asyncio.wait_for(self._wake.wait(), timeout=next_at)
                        except asyncio.TimeoutError:
                            pass
                        # After waking (timer or new entry), set wake so next
                        # loop iteration runs.
                        self._wake.set()
                else:
                    # Released something — re-check immediately.
                    async with self._lock:
                        if not self._heap:
                            self._wake.clear()
        except asyncio.CancelledError:
            # Cancel any pending waiters
            async with self._lock:
                while self._heap:
                    waiter = heapq.heappop(self._heap)
                    if not waiter.future.done():
                        waiter.future.set_exception(asyncio.CancelledError("gate stopped"))
            raise

    async def _try_release(self) -> bool:
        released = False
        async with self._lock:
            self._prune_window()
            while self._heap:
                waiter = self._heap[0]
                if waiter.future.done():
                    heapq.heappop(self._heap)
                    continue
                if len(self._window) >= self.per_minute:
                    break  # per-minute exhausted
                # Try to reserve a daily slot for this waiter
                try:
                    self.counter.reserve(closing=waiter.closing, action=waiter.label or "schwab_submit")
                except SchwabSubmissionLimitError as exc:
                    # Daily cap (either 3950 hard, or 3900 opening) reached.
                    heapq.heappop(self._heap)
                    if not waiter.future.done():
                        waiter.future.set_exception(exc)
                    self._update_closing_only_state()
                    # If it was an opening cutoff, openings will keep failing
                    # but closings should still pass — keep loop running.
                    continue
                # Both slots reserved — release waiter
                heapq.heappop(self._heap)
                self._window.append(_now_monotonic())
                if not waiter.future.done():
                    waiter.future.set_result(None)
                released = True
                self._update_closing_only_state()
        return released

    def _prune_window(self) -> None:
        cutoff = _now_monotonic() - 60.0
        while self._window and self._window[0] < cutoff:
            self._window.popleft()

    def _next_per_minute_slot_in(self) -> float | None:
        """How many seconds until the per-minute window has free capacity."""
        if not self._window or len(self._window) < self.per_minute:
            return 0.0 if self._heap else None
        oldest = self._window[0]
        return max(0.001, 60.0 - (_now_monotonic() - oldest))

    def _update_closing_only_state(self) -> None:
        state = self.counter.state()
        was = self._closing_only_state.closing_only
        is_closing_only = state.count >= self.counter.opening_threshold
        if is_closing_only != was:
            self._closing_only_state = ClosingOnlyState(
                closing_only=is_closing_only,
                reason=f"daily_count={state.count}; opening_threshold={self.counter.opening_threshold}",
                crossed_at=datetime.now(timezone.utc) if is_closing_only else None,
            )
            obs = self._closing_only_observer
            if obs is not None:
                try:
                    result = obs(self._closing_only_state)
                    if asyncio.iscoroutine(result):
                        asyncio.create_task(result)
                except Exception:
                    pass


def _now_monotonic() -> float:
    return asyncio.get_event_loop().time()
