from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
from datetime import timedelta
import logging
from typing import Awaitable, Callable, Generic, TypeVar

from telegram.error import RetryAfter

logger = logging.getLogger(__name__)

T = TypeVar("T")


@dataclass(slots=True)
class _OutboundItem(Generic[T]):
    priority: int
    coro_factory: Callable[[], Awaitable[T]]
    retry_on_flood: bool
    future: asyncio.Future[T]


class PriorityOutboundLimiter:
    """Two-tier priority gate and AIMD token-bucket rate limiter for Telegram calls."""

    def __init__(
        self,
        broadcast_rate: float = 22.0,
        min_rate: float = 5.0,
        max_rate: float = 26.0,
        max_concurrency: int = 6,
        max_flood_retries: int = 3,
    ) -> None:
        self.min_rate = float(min_rate)
        self.max_rate = float(max_rate)
        self.current_broadcast_rate = float(broadcast_rate)
        self.max_concurrency = max(1, int(max_concurrency))
        self.max_flood_retries = max(0, int(max_flood_retries))

        self._high_queue: deque[_OutboundItem[object]] = deque()
        self._low_queue: deque[_OutboundItem[object]] = deque()
        self._wake_event: asyncio.Event | None = None
        self._semaphore: asyncio.Semaphore | None = None
        self._dispatcher_task: asyncio.Task[None] | None = None
        self._in_flight: set[asyncio.Task[None]] = set()
        self._running = False

        self._flood_resume_at = 0.0
        self._next_low_slot_at = 0.0
        self._last_rate_drop_at = float("-inf")

    async def start(self) -> None:
        """Start the background dispatcher loop if not already running."""
        if self._running and self._dispatcher_task is not None and not self._dispatcher_task.done():
            return
        self._running = True
        self._wake_event = asyncio.Event()
        self._semaphore = asyncio.Semaphore(self.max_concurrency)
        self._dispatcher_task = asyncio.create_task(self._dispatch_loop())

    async def stop(self) -> None:
        """Stop the dispatcher and cancel any queued or in-flight work cleanly."""
        self._running = False
        if self._wake_event is not None:
            self._wake_event.set()

        if self._dispatcher_task is not None:
            self._dispatcher_task.cancel()
            await asyncio.gather(self._dispatcher_task, return_exceptions=True)
            self._dispatcher_task = None

        if self._in_flight:
            tasks = list(self._in_flight)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self._in_flight.clear()

        self._cancel_queue(self._high_queue)
        self._cancel_queue(self._low_queue)
        self._semaphore = None
        self._wake_event = None

    async def run(
        self,
        priority: int,
        coro_factory: Callable[[], Awaitable[T]],
        retry_on_flood: bool = False,
    ) -> T:
        """Enqueue a coroutine factory at priority 0 (interactive) or 1 (broadcast)."""
        if (
            not self._running
            or self._wake_event is None
            or self._dispatcher_task is None
            or self._dispatcher_task.done()
        ):
            return await coro_factory()

        loop = asyncio.get_running_loop()
        future: asyncio.Future[T] = loop.create_future()
        item: _OutboundItem[T] = _OutboundItem(
            priority=0 if priority == 0 else 1,
            coro_factory=coro_factory,
            retry_on_flood=retry_on_flood,
            future=future,
        )
        if item.priority == 0:
            self._high_queue.append(item)  # type: ignore[arg-type]
        else:
            self._low_queue.append(item)  # type: ignore[arg-type]

        self._wake_event.set()
        return await future

    @staticmethod
    def _cancel_queue(queue: deque[_OutboundItem[object]]) -> None:
        while queue:
            item = queue.popleft()
            if not item.future.done():
                item.future.cancel()

    @staticmethod
    def _fail_queue(queue: deque[_OutboundItem[object]], exc: BaseException) -> None:
        while queue:
            item = queue.popleft()
            if not item.future.done():
                item.future.set_exception(exc)

    def _pop_next_live(self, queue: deque[_OutboundItem[object]]) -> _OutboundItem[object] | None:
        while queue:
            item = queue.popleft()
            if not item.future.done():
                return item
        return None

    async def _wait_for_flood_pause(self, interrupt_on_high: bool) -> None:
        loop = asyncio.get_running_loop()
        while self._running:
            remaining = self._flood_resume_at - loop.time()
            if remaining <= 0:
                return
            if interrupt_on_high:
                await self._wait_until_high_or_timeout(remaining)
                if self._high_queue:
                    return
            else:
                await asyncio.sleep(remaining)

    async def _wait_until_high_or_timeout(self, timeout: float) -> None:
        if self._wake_event is None or timeout <= 0:
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while self._running and not self._high_queue:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return
            self._wake_event.clear()
            if self._high_queue or not self._running:
                return
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=remaining)
            except (asyncio.TimeoutError, TimeoutError):
                return

    async def _dispatch_loop(self) -> None:
        loop = asyncio.get_running_loop()
        assert self._wake_event is not None
        assert self._semaphore is not None

        try:
            while self._running:
                if self._high_queue:
                    await self._wait_for_flood_pause(interrupt_on_high=False)
                    if not self._running:
                        break
                    await self._semaphore.acquire()
                    if not self._running or self._flood_resume_at > loop.time():
                        self._semaphore.release()
                        continue
                    item = self._pop_next_live(self._high_queue)
                    if item is None:
                        self._semaphore.release()
                        continue
                    self._spawn_worker(item)
                    continue

                if self._low_queue:
                    await self._wait_for_flood_pause(interrupt_on_high=True)
                    if not self._running:
                        break
                    if self._high_queue:
                        continue

                    delay = self._next_low_slot_at - loop.time()
                    if delay > 0:
                        await self._wait_until_high_or_timeout(delay)
                        if not self._running:
                            break
                        if self._high_queue:
                            continue

                    await self._semaphore.acquire()
                    if not self._running or self._flood_resume_at > loop.time():
                        self._semaphore.release()
                        continue

                    # Re-check high priority after acquiring semaphore so priority=0
                    # preempts queued broadcast work as soon as a slot frees up.
                    if self._high_queue:
                        item = self._pop_next_live(self._high_queue)
                        if item is None:
                            self._semaphore.release()
                            continue
                        self._spawn_worker(item)
                        continue

                    item = self._pop_next_live(self._low_queue)
                    if item is None:
                        self._semaphore.release()
                        continue

                    rate = max(self.min_rate, self.current_broadcast_rate)
                    self._next_low_slot_at = loop.time() + (1.0 / rate)
                    self._spawn_worker(item)
                    continue

                self._wake_event.clear()
                if not self._high_queue and not self._low_queue and self._running:
                    await self._wake_event.wait()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("PriorityOutboundLimiter dispatcher crashed unexpectedly")
            self._running = False
            self._fail_queue(self._high_queue, exc)
            self._fail_queue(self._low_queue, exc)

    def _spawn_worker(self, item: _OutboundItem[object]) -> None:
        task = asyncio.create_task(self._execute_item(item))
        self._in_flight.add(task)
        task.add_done_callback(self._in_flight.discard)

    def _record_flood_throttle(self, retry_after: float | int | timedelta) -> float:
        loop = asyncio.get_running_loop()
        now = loop.time()
        retry_seconds = (
            retry_after.total_seconds()
            if isinstance(retry_after, timedelta)
            else float(retry_after)
        )
        wait_s = max(0.0, retry_seconds) + 0.3
        self._flood_resume_at = max(self._flood_resume_at, now + wait_s)

        if now - self._last_rate_drop_at >= 0.5:
            self.current_broadcast_rate = max(self.min_rate, self.current_broadcast_rate * 0.6)
            self._last_rate_drop_at = now

        return wait_s

    async def _execute_item(self, item: _OutboundItem[object]) -> None:
        assert self._semaphore is not None
        try:
            for attempt in range(self.max_flood_retries + 1):
                if item.future.done():
                    return
                try:
                    result = await item.coro_factory()
                    if item.priority == 1:
                        self.current_broadcast_rate = min(
                            self.max_rate,
                            self.current_broadcast_rate + 0.25,
                        )
                    if not item.future.done():
                        item.future.set_result(result)
                    return
                except RetryAfter as exc:
                    wait_s = self._record_flood_throttle(exc.retry_after)
                    if item.retry_on_flood and attempt < self.max_flood_retries:
                        await asyncio.sleep(wait_s)
                        continue
                    if not item.future.done():
                        item.future.set_exception(exc)
                    return
                except asyncio.CancelledError:
                    if not item.future.done():
                        item.future.cancel()
                    raise
                except BaseException as exc:
                    if not item.future.done():
                        item.future.set_exception(exc)
                    return
        finally:
            self._semaphore.release()
