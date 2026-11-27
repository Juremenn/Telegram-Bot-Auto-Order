import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from telegram.error import BadRequest, Forbidden

import bot
import config
import database as db
from broadcaster import BroadcastAlreadyRunningError, BroadcastManager
from outbound import PriorityOutboundLimiter


class _FakeBot:
    def __init__(self, send_impl) -> None:
        self._send_impl = send_impl
        self.calls: list[dict] = []
        self.edits: list[dict] = []

    async def send_message(self, **kwargs):
        self.calls.append(dict(kwargs))
        return await self._send_impl(kwargs)

    async def edit_message_text(self, **kwargs):
        self.edits.append(dict(kwargs))
        return SimpleNamespace(chat_id=kwargs.get("chat_id"), message_id=kwargs.get("message_id"))


class TestBroadcastManager(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.orig_db_path = config.DB_PATH
        self.orig_admin_id = config.ADMIN_TELEGRAM_ID
        config.DB_PATH = os.path.join(self.tmp_dir.name, "broadcaster_test.db")
        config.ADMIN_TELEGRAM_ID = 999001
        await db.init_db_async()

        self.limiter = PriorityOutboundLimiter(
            broadcast_rate=1000.0,
            min_rate=100.0,
            max_rate=1000.0,
            max_concurrency=6,
        )
        await self.limiter.start()

    async def asyncTearDown(self) -> None:
        await self.limiter.stop()
        await db.close_db_async()
        config.DB_PATH = self.orig_db_path
        config.ADMIN_TELEGRAM_ID = self.orig_admin_id
        self.tmp_dir.cleanup()

    async def test_broadcast_marks_forbidden_inactive_and_falls_back_only_on_html_error(self) -> None:
        for uid in (101, 102, 103):
            await db.upsert_user_async(uid, f"user_{uid}", f"User {uid}")

        async def fake_send(kwargs: dict):
            chat_id = kwargs["chat_id"]
            parse_mode = kwargs.get("parse_mode")
            if chat_id == 102:
                raise Forbidden("Forbidden: bot was blocked by the user")
            if chat_id == 103 and parse_mode is not None:
                raise BadRequest("Can't parse entities: unsupported start tag")
            return SimpleNamespace(chat_id=chat_id, message_id=1)

        fake_bot = _FakeBot(fake_send)
        mgr = BroadcastManager(bot=fake_bot, limiter=self.limiter, checkpoint_interval=2)
        try:
            job_id = await mgr.enqueue_and_start(admin_id=config.ADMIN_TELEGRAM_ID, text="<b>Hello</b> <bad>")
            await mgr.wait_current_job()
        finally:
            await mgr.stop()

        job = await db.get_broadcast_job_async(job_id)
        self.assertIsNotNone(job)
        self.assertEqual(job["status"], "COMPLETED")
        self.assertEqual(job["sent_count"], 2)
        self.assertEqual(job["fail_count"], 1)

        calls_102 = [c for c in fake_bot.calls if c["chat_id"] == 102]
        self.assertEqual(len(calls_102), 1)

        calls_103 = [c for c in fake_bot.calls if c["chat_id"] == 103]
        self.assertEqual(len(calls_103), 2)
        self.assertIsNotNone(calls_103[0].get("parse_mode"))
        self.assertIsNone(calls_103[1].get("parse_mode"))

        active_users = await db.get_all_active_users_async()
        self.assertEqual([u["telegram_id"] for u in active_users], [101, 103])

    async def test_broadcast_resumes_from_checkpoint_without_resending(self) -> None:
        for uid in (201, 202, 203, 204):
            await db.upsert_user_async(uid, f"user_{uid}", f"User {uid}")

        user_202_id = await db.get_user_db_id_async(202)
        self.assertIsNotNone(user_202_id)

        job_id = await db.create_broadcast_job_async(
            admin_id=config.ADMIN_TELEGRAM_ID,
            message_text="Resume broadcast",
            total_users=4,
        )
        await db.update_broadcast_checkpoint_async(
            job_id=job_id,
            last_user_id=user_202_id,
            sent_count=2,
            fail_count=0,
        )

        async def fake_send(kwargs: dict):
            return SimpleNamespace(chat_id=kwargs["chat_id"], message_id=1)

        fake_bot = _FakeBot(fake_send)
        mgr = BroadcastManager(bot=fake_bot, limiter=self.limiter, checkpoint_interval=2)
        try:
            await mgr.resume_pending_jobs()
            await mgr.wait_current_job()
        finally:
            await mgr.stop()

        delivered_user_chats = [
            c["chat_id"] for c in fake_bot.calls if c["chat_id"] in {201, 202, 203, 204}
        ]
        self.assertEqual(delivered_user_chats, [203, 204])

        job = await db.get_broadcast_job_async(job_id)
        self.assertIsNotNone(job)
        self.assertEqual(job["status"], "COMPLETED")
        self.assertEqual(job["sent_count"], 4)
        self.assertEqual(job["fail_count"], 0)

    async def test_handle_admin_broadcast_send_returns_immediately_and_enqueues(self) -> None:
        for uid in (301, 302):
            await db.upsert_user_async(uid, f"user_{uid}", f"User {uid}")

        send_started = asyncio.Event()
        release_send = asyncio.Event()

        async def slow_send(kwargs: dict):
            if kwargs["chat_id"] in {301, 302}:
                send_started.set()
                await release_send.wait()
            return SimpleNamespace(chat_id=kwargs["chat_id"], message_id=99)

        fake_bot = _FakeBot(slow_send)
        mgr = BroadcastManager(bot=fake_bot, limiter=self.limiter, checkpoint_interval=2)

        orig_mgr = getattr(bot, "_broadcast_manager", None)
        orig_limiter = getattr(bot, "_outbound_limiter", None)
        bot._outbound_limiter = self.limiter
        bot._broadcast_manager = mgr

        try:
            status_msg = SimpleNamespace(chat_id=config.ADMIN_TELEGRAM_ID, message_id=50)
            query = MagicMock()
            query.data = "admin_bcast:send"
            query.message = SimpleNamespace(
                chat_id=config.ADMIN_TELEGRAM_ID,
                message_id=50,
                text="Pratinjau",
                caption=None,
                photo=None,
                animation=None,
            )
            query.edit_message_text = AsyncMock(return_value=status_msg)

            update = MagicMock()
            update.effective_user = SimpleNamespace(id=config.ADMIN_TELEGRAM_ID)
            update.effective_chat = SimpleNamespace(id=config.ADMIN_TELEGRAM_ID)
            update.callback_query = query
            update.message = None

            context = MagicMock()
            context.bot = fake_bot
            context.user_data = {
                "admin_state": "BROADCAST_CONFIRM",
                "broadcast_text": "Promo kilat!",
            }

            await asyncio.wait_for(
                bot._handle_admin_broadcast_send(update, context),
                timeout=0.3,
            )

            self.assertTrue(mgr.is_running)
            await asyncio.wait_for(send_started.wait(), timeout=0.5)
            release_send.set()
            await asyncio.wait_for(mgr.wait_current_job(), timeout=1.0)
        finally:
            release_send.set()
            await mgr.stop()
            bot._broadcast_manager = orig_mgr
            bot._outbound_limiter = orig_limiter

    async def test_concurrent_enqueue_raises_already_running_error(self) -> None:
        for uid in (401, 402):
            await db.upsert_user_async(uid, f"user_{uid}", f"User {uid}")

        release_send = asyncio.Event()

        async def slow_send(kwargs: dict):
            if kwargs["chat_id"] in {401, 402}:
                await release_send.wait()
            return SimpleNamespace(chat_id=kwargs["chat_id"], message_id=1)

        fake_bot = _FakeBot(slow_send)
        mgr = BroadcastManager(bot=fake_bot, limiter=self.limiter, checkpoint_interval=2)
        try:
            results = await asyncio.gather(
                mgr.enqueue_and_start(admin_id=config.ADMIN_TELEGRAM_ID, text="First"),
                mgr.enqueue_and_start(admin_id=config.ADMIN_TELEGRAM_ID, text="Second"),
                return_exceptions=True,
            )
            job_ids = [r for r in results if isinstance(r, int)]
            errors = [r for r in results if isinstance(r, BroadcastAlreadyRunningError)]
            self.assertEqual(len(job_ids), 1)
            self.assertEqual(len(errors), 1)

            running_jobs = await db.get_running_broadcast_jobs_async()
            self.assertEqual(len(running_jobs), 1)

            release_send.set()
            await asyncio.wait_for(mgr.wait_current_job(), timeout=1.0)
        finally:
            release_send.set()
            await mgr.stop()

    async def test_stop_flushes_checkpoint_on_cancellation(self) -> None:
        for uid in (501, 502, 503, 504):
            await db.upsert_user_async(uid, f"user_{uid}", f"User {uid}")

        second_chunk_started = asyncio.Event()
        never_release = asyncio.Event()

        async def fake_send(kwargs: dict):
            chat_id = kwargs["chat_id"]
            if chat_id in {503, 504}:
                second_chunk_started.set()
                await never_release.wait()
            return SimpleNamespace(chat_id=chat_id, message_id=1)

        fake_bot = _FakeBot(fake_send)
        mgr = BroadcastManager(
            bot=fake_bot,
            limiter=self.limiter,
            checkpoint_interval=10,
            chunk_size=2,
        )
        job_id = await mgr.enqueue_and_start(admin_id=config.ADMIN_TELEGRAM_ID, text="Interruptible")
        await asyncio.wait_for(second_chunk_started.wait(), timeout=1.0)
        await mgr.stop()

        job = await db.get_broadcast_job_async(job_id)
        self.assertIsNotNone(job)
        self.assertEqual(job["status"], "RUNNING")
        self.assertEqual(job["sent_count"], 2)
        user_502_id = await db.get_user_db_id_async(502)
        self.assertEqual(job["last_user_id"], user_502_id)

    async def test_bad_request_inactive_and_generic_do_not_retry_plain_text(self) -> None:
        for uid in (601, 602, 603):
            await db.upsert_user_async(uid, f"user_{uid}", f"User {uid}")

        async def fake_send(kwargs: dict):
            chat_id = kwargs["chat_id"]
            if chat_id == 601:
                raise BadRequest("Bad Request: chat not found")
            if chat_id == 602:
                raise BadRequest("Bad Request: user is deactivated")
            if chat_id == 603:
                raise BadRequest("Bad Request: message is too long")
            return SimpleNamespace(chat_id=chat_id, message_id=1)

        fake_bot = _FakeBot(fake_send)
        mgr = BroadcastManager(bot=fake_bot, limiter=self.limiter, checkpoint_interval=3)
        try:
            job_id = await mgr.enqueue_and_start(admin_id=config.ADMIN_TELEGRAM_ID, text="Test")
            await mgr.wait_current_job()
        finally:
            await mgr.stop()

        job = await db.get_broadcast_job_async(job_id)
        self.assertIsNotNone(job)
        self.assertEqual(job["status"], "COMPLETED")
        self.assertEqual(job["sent_count"], 0)
        self.assertEqual(job["fail_count"], 3)

        for uid in (601, 602, 603):
            self.assertEqual(len([c for c in fake_bot.calls if c["chat_id"] == uid]), 1)

        active_users = await db.get_all_active_users_async()
        self.assertEqual([u["telegram_id"] for u in active_users], [603])


if __name__ == "__main__":
    unittest.main()
