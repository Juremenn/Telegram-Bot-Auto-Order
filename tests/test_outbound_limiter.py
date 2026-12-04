import asyncio
from datetime import timedelta
import unittest
from unittest.mock import patch

from telegram.error import RetryAfter

from outbound import PriorityOutboundLimiter


class TestPriorityOutboundLimiter(unittest.IsolatedAsyncioTestCase):
    async def test_high_priority_executes_before_low_priority(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=20.0, max_concurrency=1)
        await limiter.start()
        try:
            execution_order: list[str] = []
            first_started = asyncio.Event()
            release_first = asyncio.Event()

            async def first_low() -> str:
                execution_order.append("low-0")
                first_started.set()
                await release_first.wait()
                return "low-0"

            def make_task(label: str):
                async def _coro() -> str:
                    execution_order.append(label)
                    return label

                return _coro

            low_tasks = [asyncio.create_task(limiter.run(priority=1, coro_factory=first_low))]
            await first_started.wait()

            for idx in range(1, 5):
                low_tasks.append(
                    asyncio.create_task(limiter.run(priority=1, coro_factory=make_task(f"low-{idx}")))
                )

            high_task = asyncio.create_task(limiter.run(priority=0, coro_factory=make_task("high")))
            await asyncio.sleep(0)

            release_first.set()
            results = await asyncio.gather(*low_tasks, high_task)

            self.assertEqual(results[-1], "high")
            self.assertEqual(execution_order[0], "low-0")
            self.assertEqual(execution_order[1], "high")
            self.assertEqual(execution_order[2:], ["low-1", "low-2", "low-3", "low-4"])
        finally:
            await limiter.stop()

    async def test_retry_after_triggers_backoff_and_reduces_rate(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=20.0, min_rate=5.0, max_rate=26.0)
        initial_rate = limiter.current_broadcast_rate
        await limiter.start()
        try:
            attempts = 0

            async def flaky_send() -> str:
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    raise RetryAfter(0.05)
                return "ok"

            result = await limiter.run(priority=1, coro_factory=flaky_send, retry_on_flood=True)

            self.assertEqual(result, "ok")
            self.assertEqual(attempts, 2)
            self.assertLess(limiter.current_broadcast_rate, initial_rate)
            self.assertGreaterEqual(limiter.current_broadcast_rate, 5.0)
        finally:
            await limiter.stop()

    async def test_aimd_recovers_rate_on_success(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=24.5, min_rate=5.0, max_rate=25.0)
        await limiter.start()
        try:
            async def ok_send() -> str:
                return "ok"

            await limiter.run(priority=1, coro_factory=ok_send)
            after_one = limiter.current_broadcast_rate
            self.assertGreater(after_one, 24.5)
            self.assertLessEqual(after_one, 25.0)

            for _ in range(5):
                await limiter.run(priority=1, coro_factory=ok_send)

            self.assertEqual(limiter.current_broadcast_rate, 25.0)
        finally:
            await limiter.stop()

    async def test_stop_cancels_queued_futures_cleanly(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=1.0, max_concurrency=1)
        await limiter.start()

        first_started = asyncio.Event()
        never_set = asyncio.Event()

        async def blocking_low() -> str:
            first_started.set()
            await never_set.wait()
            return "never"

        async def queued_low() -> str:
            return "queued"

        t0 = asyncio.create_task(limiter.run(priority=1, coro_factory=blocking_low))
        await first_started.wait()
        queued = [asyncio.create_task(limiter.run(priority=1, coro_factory=queued_low)) for _ in range(3)]
        await asyncio.sleep(0)

        await asyncio.wait_for(limiter.stop(), timeout=1.0)
        await asyncio.wait_for(limiter.stop(), timeout=1.0)  # idempotent stop

        outcomes = await asyncio.wait_for(
            asyncio.gather(t0, *queued, return_exceptions=True),
            timeout=1.0,
        )
        for outcome in outcomes:
            self.assertIsInstance(outcome, asyncio.CancelledError)

    async def test_high_priority_interrupts_slow_low_token_bucket_wait(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=0.5, min_rate=0.5, max_concurrency=2)
        await limiter.start()
        slow_low_task: asyncio.Task[str] | None = None
        try:
            async def ok_low() -> str:
                return "low"

            async def ok_high() -> str:
                return "high"

            # First P1 consumes the immediate slot and sets a 2.0s interval for the next P1.
            self.assertEqual(await limiter.run(priority=1, coro_factory=ok_low), "low")

            slow_low_task = asyncio.create_task(limiter.run(priority=1, coro_factory=ok_low))
            await asyncio.sleep(0.02)

            high_result = await asyncio.wait_for(
                limiter.run(priority=0, coro_factory=ok_high),
                timeout=0.3,
            )
            self.assertEqual(high_result, "high")
            self.assertFalse(slow_low_task.done())
        finally:
            await limiter.stop()
            if slow_low_task is not None:
                await asyncio.gather(slow_low_task, return_exceptions=True)

    async def test_timedelta_retry_after_and_unstarted_fallback(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=20.0, min_rate=5.0, max_rate=26.0)

        async def direct_call() -> str:
            return "direct"

        # Before start(), run() executes directly as a safe fallback.
        self.assertEqual(await limiter.run(priority=1, coro_factory=direct_call), "direct")

        initial_rate = limiter.current_broadcast_rate
        await limiter.start()
        try:
            attempts = 0

            async def flaky_timedelta() -> str:
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    raise RetryAfter(timedelta(seconds=0.05))
                return "ok"

            result = await limiter.run(priority=1, coro_factory=flaky_timedelta, retry_on_flood=True)
            self.assertEqual(result, "ok")
            self.assertEqual(attempts, 2)
            self.assertLess(limiter.current_broadcast_rate, initial_rate)
        finally:
            await limiter.stop()

    async def test_wait_until_high_or_timeout_handles_py310_asyncio_timeout_error(self) -> None:
        """On Python 3.10 asyncio.TimeoutError does not inherit from builtin TimeoutError."""

        class _Py310AsyncioTimeoutError(Exception):
            pass

        limiter = PriorityOutboundLimiter(broadcast_rate=20.0, min_rate=5.0, max_rate=26.0)
        await limiter.start()
        try:
            async def fake_wait_for(coro, timeout=None):
                coro.close()
                raise _Py310AsyncioTimeoutError()

            with (
                patch.object(asyncio, "TimeoutError", _Py310AsyncioTimeoutError),
                patch.object(asyncio, "wait_for", side_effect=fake_wait_for),
            ):
                await limiter._wait_until_high_or_timeout(0.05)
        finally:
            await limiter.stop()

    async def test_dispatcher_crash_fails_queued_futures_and_allows_recovery(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=20.0, max_concurrency=2)
        await limiter.start()
        try:
            with patch.object(limiter, "_pop_next_live", side_effect=RuntimeError("boom")):
                with self.assertRaises(RuntimeError):
                    await asyncio.wait_for(
                        limiter.run(priority=1, coro_factory=lambda: asyncio.sleep(0, result="x")),
                        timeout=0.5,
                    )

            # Subsequent call must not deadlock even while dispatcher is down.
            async def fallback_call() -> str:
                return "fallback"

            result = await asyncio.wait_for(
                limiter.run(priority=0, coro_factory=fallback_call),
                timeout=0.5,
            )
            self.assertEqual(result, "fallback")

            # Restarting the limiter must bring the dispatcher back alive.
            await limiter.start()
            self.assertIsNotNone(limiter._dispatcher_task)
            self.assertFalse(limiter._dispatcher_task.done())
            result2 = await asyncio.wait_for(
                limiter.run(priority=1, coro_factory=fallback_call),
                timeout=0.5,
            )
            self.assertEqual(result2, "fallback")
        finally:
            await limiter.stop()


if __name__ == "__main__":
    unittest.main()
