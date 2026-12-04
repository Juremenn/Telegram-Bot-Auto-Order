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

    async def test_broadcast_confirm_reply_keyboard_navigates_and_clears_state(self) -> None:
        admin_id = config.ADMIN_TELEGRAM_ID
        await db.set_admin_state_async(admin_id, "BROADCAST_CONFIRM", {"broadcast_text": "Halo"})

        user = SimpleNamespace(id=admin_id, username="owner", full_name="Owner")
        message = SimpleNamespace(text=bot._BTN_MAIN_MENU, reply_text=AsyncMock(), delete=AsyncMock())
        update = SimpleNamespace(
            effective_user=user,
            effective_chat=SimpleNamespace(id=admin_id),
            message=message,
            callback_query=None,
        )
        context = SimpleNamespace(
            bot=SimpleNamespace(send_message=AsyncMock(), delete_message=AsyncMock()),
            user_data={"admin_state": "BROADCAST_CONFIRM", "broadcast_text": "Halo"},
        )

        show_main_mock = AsyncMock()
        with (
            patch.object(bot, "_cleanup_catalog_messages", AsyncMock()),
            patch.object(bot, "_clear_reply_keyboard", AsyncMock()),
            patch.object(bot, "_show_main_menu", show_main_mock),
        ):
            await bot.handle_text_input(update, context)

        show_main_mock.assert_awaited_once()
        self.assertNotIn("admin_state", context.user_data)
        self.assertNotIn("broadcast_text", context.user_data)
        state, _ = await db.get_admin_state_async(admin_id)
        self.assertEqual(state, "")

    async def test_broadcast_confirm_text_input_replies_with_confirmation_prompt(self) -> None:
        admin_id = config.ADMIN_TELEGRAM_ID
        await db.set_admin_state_async(admin_id, "BROADCAST_CONFIRM", {"broadcast_text": "Halo"})

        user = SimpleNamespace(id=admin_id, username="owner", full_name="Owner")
        reply_mock = AsyncMock()
        message = SimpleNamespace(text="tes pesan biasa", reply_text=reply_mock)
        update = SimpleNamespace(
            effective_user=user,
            effective_chat=SimpleNamespace(id=admin_id),
            message=message,
            callback_query=None,
        )
        context = SimpleNamespace(
            bot=SimpleNamespace(),
            user_data={"admin_state": "BROADCAST_CONFIRM", "broadcast_text": "Halo"},
        )

        await bot.handle_text_input(update, context)

        reply_mock.assert_awaited_once()
        kwargs = reply_mock.call_args.kwargs
        markup = kwargs.get("reply_markup")
        self.assertIsNotNone(markup)
        callbacks = [btn.callback_data for row in markup.inline_keyboard for btn in row]
        self.assertIn("admin_bcast:send", callbacks)
        self.assertIn("admin_cancel:stock:0", callbacks)

    async def test_broadcast_send_early_returns_and_clear_admin_state_clear_broadcast_state(self) -> None:
        admin_id = config.ADMIN_TELEGRAM_ID

        # 1. _clear_admin_state must also remove broadcast_text
        context_clear = SimpleNamespace(
            user_data={"admin_state": "BROADCAST_CONFIRM", "broadcast_text": "Old"}
        )
        await db.set_admin_state_async(admin_id, "BROADCAST_CONFIRM", {"broadcast_text": "Old"})
        await bot._clear_admin_state(admin_id, context_clear)
        self.assertNotIn("broadcast_text", context_clear.user_data)
        self.assertNotIn("admin_state", context_clear.user_data)

        # 2. Early return when bcast_text is missing must clear stale BROADCAST_CONFIRM
        await db.set_admin_state_async(admin_id, "BROADCAST_CONFIRM", {})
        query = MagicMock()
        query.data = "admin_bcast:send"
        query.message = SimpleNamespace(
            chat_id=admin_id, message_id=10, text="Pratinjau", caption=None, photo=None, animation=None
        )
        query.edit_message_text = AsyncMock()
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=admin_id, username="owner", full_name="Owner"),
            effective_chat=SimpleNamespace(id=admin_id),
            callback_query=query,
            message=None,
        )
        context = SimpleNamespace(
            bot=SimpleNamespace(send_message=AsyncMock()),
            user_data={"admin_state": "BROADCAST_CONFIRM"},
        )

        orig_mgr = bot._broadcast_manager
        bot._broadcast_manager = None
        try:
            await bot._handle_admin_broadcast_send(update, context)
        finally:
            bot._broadcast_manager = orig_mgr

        self.assertNotIn("admin_state", context.user_data)
        state, _ = await db.get_admin_state_async(admin_id)
        self.assertEqual(state, "")

        # 3. Early return when another broadcast is running must also clear BROADCAST_CONFIRM
        await db.set_admin_state_async(admin_id, "BROADCAST_CONFIRM", {"broadcast_text": "New"})
        context2 = SimpleNamespace(
            bot=SimpleNamespace(send_message=AsyncMock()),
            user_data={"admin_state": "BROADCAST_CONFIRM", "broadcast_text": "New"},
        )
        fake_running_mgr = SimpleNamespace(is_running=True)
        bot._broadcast_manager = fake_running_mgr
        try:
            await bot._handle_admin_broadcast_send(update, context2)
        finally:
            bot._broadcast_manager = orig_mgr

        self.assertNotIn("admin_state", context2.user_data)
        self.assertNotIn("broadcast_text", context2.user_data)
        state2, _ = await db.get_admin_state_async(admin_id)
        self.assertEqual(state2, "")

    async def test_broadcast_input_rejects_over_4096_and_handles_near_limit_preview(self) -> None:
        admin_id = config.ADMIN_TELEGRAM_ID
        user = SimpleNamespace(id=admin_id, username="owner", full_name="Owner")

        # 1. Text > 4096 chars gets explicit length error (not misleading HTML error)
        over_text = "A" * 4100
        reply_over = AsyncMock()
        update_over = SimpleNamespace(
            effective_user=user,
            effective_chat=SimpleNamespace(id=admin_id),
            message=SimpleNamespace(text=over_text, reply_text=reply_over),
            callback_query=None,
        )
        context_over = SimpleNamespace(
            bot=SimpleNamespace(),
            user_data={"admin_state": "BROADCAST_INPUT"},
        )
        await bot.handle_text_input(update_over, context_over)
        reply_over.assert_awaited_once()
        sent_err = reply_over.call_args.args[0]
        self.assertIn("4096", sent_err)
        self.assertEqual(context_over.user_data.get("admin_state"), "BROADCAST_INPUT")

        # 2. Text of 4000 chars (<= 4096, but preview wrapper > 4096) succeeds
        near_limit_text = "B" * 4000

        async def strict_reply(text, **kwargs):
            if len(text) > 4096:
                raise BadRequest("Message is too long")
            return SimpleNamespace(chat_id=admin_id, message_id=77)

        reply_near = AsyncMock(side_effect=strict_reply)
        update_near = SimpleNamespace(
            effective_user=user,
            effective_chat=SimpleNamespace(id=admin_id),
            message=SimpleNamespace(text=near_limit_text, reply_text=reply_near),
            callback_query=None,
        )
        context_near = SimpleNamespace(
            bot=SimpleNamespace(),
            user_data={"admin_state": "BROADCAST_INPUT"},
        )
        await bot.handle_text_input(update_near, context_near)
        self.assertEqual(context_near.user_data.get("admin_state"), "BROADCAST_CONFIRM")
        self.assertEqual(context_near.user_data.get("broadcast_text"), near_limit_text)

    async def test_cmd_start_clears_stale_broadcast_confirm_state_for_admin(self) -> None:
        admin_id = config.ADMIN_TELEGRAM_ID
        await db.set_admin_state_async(admin_id, "BROADCAST_CONFIRM", {"broadcast_text": "Halo"})

        user = SimpleNamespace(id=admin_id, username="owner", full_name="Owner", first_name="Owner")
        update = SimpleNamespace(
            effective_user=user,
            effective_chat=SimpleNamespace(id=admin_id),
            message=SimpleNamespace(reply_text=AsyncMock()),
        )
        context = SimpleNamespace(
            bot=SimpleNamespace(),
            user_data={"admin_state": "BROADCAST_CONFIRM", "broadcast_text": "Halo"},
        )

        with (
            patch.object(bot, "_clear_reply_keyboard", AsyncMock()),
            patch.object(bot, "_send_menu_photo", AsyncMock(return_value=True)),
        ):
            await bot.cmd_start(update, context)

        self.assertNotIn("admin_state", context.user_data)
        self.assertNotIn("broadcast_text", context.user_data)
        state, _ = await db.get_admin_state_async(admin_id)
        self.assertEqual(state, "")

    async def test_broadcast_unexpected_job_error_notifies_admin(self) -> None:
        async def fake_send(kwargs: dict):
            return SimpleNamespace(chat_id=kwargs["chat_id"], message_id=1)

        fake_bot = _FakeBot(fake_send)
        mgr = BroadcastManager(bot=fake_bot, limiter=self.limiter, checkpoint_interval=2)
        try:
            with patch.object(db, "get_all_active_users_async", AsyncMock(side_effect=RuntimeError("db boom"))):
                await mgr.enqueue_and_start(admin_id=config.ADMIN_TELEGRAM_ID, text="Hello")
                await mgr.wait_current_job()
        finally:
            await mgr.stop()

        admin_msgs = [c for c in fake_bot.calls if c["chat_id"] == config.ADMIN_TELEGRAM_ID]
        self.assertEqual(len(admin_msgs), 1)
        self.assertIn("gagal", admin_msgs[0]["text"].lower())


if __name__ == "__main__":
    unittest.main()
