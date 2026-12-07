import asyncio
import importlib.util
import io
import os
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from telegram.error import Forbidden, NetworkError, RetryAfter, TimedOut
from telegram.ext import Application

import bot
import config
import database as db
import webhook


class TestChannelInvoiceReliability(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.orig_db_path = config.DB_PATH
        self.orig_admin_id = config.ADMIN_TELEGRAM_ID
        self.orig_force_sub = config.FORCE_SUB_CHANNEL
        self.orig_app = bot._app
        self.orig_standalone_bot = bot._standalone_bot
        self.orig_limiter = bot._outbound_limiter

        config.DB_PATH = os.path.join(self.tmp_dir.name, "invoice_test.db")
        config.ADMIN_TELEGRAM_ID = 999888
        config.FORCE_SUB_CHANNEL = "@nelstores"
        bot._app = None
        bot._standalone_bot = None
        bot._outbound_limiter = None

        await db.init_db_async()
        await db.upsert_user_async(1180922593, "sunigla", "Pikes")
        self.user_db_id = await db.get_user_db_id_async(1180922593)
        self.product_id = await db.add_product_async(
            name="Jaspay Google AI Pro 12/18 Months - HEAD (ALL REGION)",
            description="Test product",
            price=45000,
            stock=-1,
            delivery_content="account@example.com:secret",
        )

    async def asyncTearDown(self) -> None:
        if bot._standalone_bot is not None and bot._standalone_bot is not self.orig_standalone_bot:
            try:
                await bot.close_standalone_bot()
            except Exception:
                bot._standalone_bot = None
        bot._app = self.orig_app
        bot._standalone_bot = self.orig_standalone_bot
        bot._outbound_limiter = self.orig_limiter
        await db.close_db_async()
        config.DB_PATH = self.orig_db_path
        config.ADMIN_TELEGRAM_ID = self.orig_admin_id
        config.FORCE_SUB_CHANNEL = self.orig_force_sub
        self.tmp_dir.cleanup()

    async def _create_order(self, order_ref: str = "ORD-20261207-E36C30"):
        await db.create_order_async(
            order_ref=order_ref,
            user_id=self.user_db_id,
            product_id=self.product_id,
            qty=1,
            base_amount=45000,
        )
        await db.update_order_paykita_async(
            order_ref=order_ref,
            paykita_id=f"pk_{order_ref}",
            final_amount=45000,
            qris_data="000201",
            checkout_url="https://example.com/pay",
            payment_info="{}",
        )
        order = await db.get_order_by_ref_async(order_ref)
        assert order is not None
        return order

    async def test_embedded_webhook_reuses_main_bot_module_without_double_import(self) -> None:
        """Running `python bot.py` registers __main__; webhook must reuse that live module, not import a second bot."""
        saved_main = sys.modules.get("__main__")
        saved_bot = sys.modules.get("bot")
        try:
            sys.modules.pop("bot", None)
            with patch.object(Application, "run_polling"):
                spec = importlib.util.spec_from_file_location("__main__", bot.__file__)
                assert spec is not None and spec.loader is not None
                main_mod = importlib.util.module_from_spec(spec)
                sys.modules["__main__"] = main_mod
                spec.loader.exec_module(main_mod)

            self.assertIsNotNone(main_mod._app)
            resolved = webhook._get_bot_module()
            self.assertIs(resolved, main_mod)
            self.assertIs(resolved._app, main_mod._app)

            # End-to-end webhook fulfillment must use main_mod._app.bot and post channel invoice
            invoice_posted = asyncio.Event()
            fake_bot = SimpleNamespace(
                send_photo=AsyncMock(side_effect=lambda **kw: (invoice_posted.set(), SimpleNamespace(chat_id=kw["chat_id"], message_id=701))[1]),
                send_message=AsyncMock(return_value=SimpleNamespace(chat_id=1180922593, message_id=702)),
                delete_message=AsyncMock(),
                pin_chat_message=AsyncMock(),
            )
            spawned: list[asyncio.Task] = []
            main_mod._app = SimpleNamespace(
                bot=fake_bot,
                create_task=lambda coro: (spawned.append(asyncio.create_task(coro)) or spawned[-1]),
            )
            main_mod._standalone_bot = None

            order = await self._create_order("ORD-EMBED-001")
            await webhook._process_webhook_event(
                {
                    "event": "order.paid",
                    "data": {
                        "order_id": order["paykita_id"],
                        "reference": "ORD-EMBED-001",
                        "status": "paid",
                    },
                }
            )
            await asyncio.wait_for(invoice_posted.wait(), timeout=3.0)
            if spawned:
                await asyncio.gather(*spawned)
            self.assertIsNone(main_mod._standalone_bot)
            fake_bot.send_photo.assert_awaited_once()
            self.assertEqual(fake_bot.send_photo.await_args.kwargs["chat_id"], "@nelstores")
        finally:
            if saved_main is not None:
                sys.modules["__main__"] = saved_main
            if saved_bot is not None:
                sys.modules["bot"] = saved_bot

    async def test_get_bot_serializes_concurrent_standalone_init_and_cleans_up_on_error(self) -> None:
        """Concurrent _get_bot() callers must wait for initialize() to finish and not leak a failed instance."""
        init_started = asyncio.Event()
        allow_finish = asyncio.Event()
        created_instances: list[MagicMock] = []
        fail_first = True

        def fake_bot_ctor(*, token: str, request=None, **kwargs):
            nonlocal fail_first
            inst = MagicMock()
            inst.token = token
            inst.request = request
            inst.initialized = False
            inst.shutdown = AsyncMock()
            should_fail = fail_first
            fail_first = False

            async def _init():
                if should_fail:
                    raise NetworkError("transient init failure")
                init_started.set()
                await allow_finish.wait()
                inst.initialized = True

            inst.initialize = AsyncMock(side_effect=_init)
            created_instances.append(inst)
            return inst

        with patch.object(bot, "Bot", side_effect=fake_bot_ctor):
            with self.assertRaises(NetworkError):
                await bot._get_bot()
            self.assertIsNone(bot._standalone_bot)
            created_instances[0].shutdown.assert_awaited_once()

            t1 = asyncio.create_task(bot._get_bot())
            await asyncio.wait_for(init_started.wait(), timeout=1.0)
            t2 = asyncio.create_task(bot._get_bot())
            await asyncio.sleep(0.02)
            # Second caller must still be waiting for initialize() to finish!
            self.assertFalse(t2.done())

            allow_finish.set()
            b1, b2 = await asyncio.gather(t1, t2)

        self.assertIs(b1, b2)
        self.assertTrue(b1.initialized)
        self.assertEqual(len(created_instances), 2)
        self.assertIsNotNone(b1.request)
        self.assertGreaterEqual(b1.request._client.timeout.read, 20.0)
        self.assertGreaterEqual(b1.request._client.timeout.connect, 10.0)
        self.assertGreaterEqual(b1.request._client.timeout.pool, 10.0)
        for inst in created_instances:
            if inst.request is not None:
                await inst.request.shutdown()

    async def test_send_channel_invoice_retries_transient_error_with_fresh_photo_bytes(self) -> None:
        """RetryAfter/TimedOut on send_photo must retry with non-empty JPEG bytes, not an exhausted BytesIO."""
        order = await self._create_order("ORD-RETRY-001")
        received_payloads: list[bytes] = []

        async def fake_send_photo(**kwargs):
            photo = kwargs["photo"]
            if isinstance(photo, io.BytesIO):
                data = photo.read()
            elif isinstance(photo, (bytes, bytearray)):
                data = bytes(photo)
            else:
                data = getattr(photo, "input_file_content", b"")
            received_payloads.append(data)
            if len(received_payloads) == 1:
                raise RetryAfter(0.01)
            if len(received_payloads) == 2:
                raise TimedOut("upload read timeout")
            return SimpleNamespace(chat_id=kwargs["chat_id"], message_id=777)

        fake_bot = SimpleNamespace(
            send_photo=AsyncMock(side_effect=fake_send_photo),
            send_message=AsyncMock(),
        )
        bot._app = SimpleNamespace(bot=fake_bot)

        with patch.object(bot.asyncio, "sleep", AsyncMock()):
            await bot._send_channel_invoice("ORD-RETRY-001", order)

        self.assertEqual(fake_bot.send_photo.await_count, 3)
        for payload in received_payloads:
            self.assertGreater(len(payload), 1000)
            self.assertTrue(payload.startswith(b"\xff\xd8\xff"))
        caption = fake_bot.send_photo.await_args.kwargs["caption"]
        self.assertIn("&amp;", caption)
        self.assertNotIn(" & ", caption)

    async def test_send_channel_invoice_falls_back_to_text_when_image_generation_fails(self) -> None:
        """If Pillow invoice image rendering raises, fallback to posting text invoice to the channel."""
        order = await self._create_order("ORD-FALLBACK-001")
        fake_bot = SimpleNamespace(
            send_photo=AsyncMock(),
            send_message=AsyncMock(return_value=SimpleNamespace(chat_id="@nelstores", message_id=888)),
        )
        bot._app = SimpleNamespace(bot=fake_bot)

        with patch.object(bot, "generate_invoice_image_async", AsyncMock(side_effect=RuntimeError("pillow error"))):
            await bot._send_channel_invoice("ORD-FALLBACK-001", order)

        fake_bot.send_photo.assert_not_awaited()
        fake_bot.send_message.assert_awaited_once()
        kwargs = fake_bot.send_message.await_args.kwargs
        self.assertEqual(kwargs["chat_id"], "@nelstores")
        self.assertIn("ORD-FALLBACK-001", kwargs["text"])
        self.assertIn("INVOICE PEMBELIAN BERHASIL", kwargs["text"])

    async def test_send_channel_invoice_catches_get_bot_error_and_alerts_admin_on_channel_error(self) -> None:
        """_get_bot() failure must not crash unhandled; permanent channel error must alert admin."""
        order = await self._create_order("ORD-ALERT-001")

        # Case 1: _get_bot() fails — must be caught cleanly (no uncaught exception)
        with patch.object(bot, "_get_bot", AsyncMock(side_effect=NetworkError("cannot init bot"))):
            await bot._send_channel_invoice("ORD-ALERT-001", order)

        # Case 2: Channel Forbidden — must notify admin with order_ref & reason
        admin_alerts: list[dict] = []

        async def fake_send_message(**kwargs):
            if kwargs["chat_id"] == config.ADMIN_TELEGRAM_ID:
                admin_alerts.append(kwargs)
                return SimpleNamespace(chat_id=kwargs["chat_id"], message_id=901)
            raise Forbidden("Forbidden: bot is not a member of the channel chat")

        fake_bot = SimpleNamespace(
            send_photo=AsyncMock(side_effect=Forbidden("Forbidden: bot is not a member of the channel chat")),
            send_message=AsyncMock(side_effect=fake_send_message),
        )
        bot._app = SimpleNamespace(bot=fake_bot)

        await bot._send_channel_invoice("ORD-ALERT-001", order)

        self.assertEqual(len(admin_alerts), 1)
        self.assertIn("ORD-ALERT-001", admin_alerts[0]["text"])
        self.assertIn("@nelstores", admin_alerts[0]["text"])
        self.assertIn("Forbidden", admin_alerts[0]["text"])

    async def test_channel_normalization_and_tracked_background_invoice_in_standalone_mode(self) -> None:
        """Channel handle normalization and tracked task execution when _app is None."""
        self.assertEqual(bot._normalize_channel_id("nelstores"), "@nelstores")
        self.assertEqual(bot._normalize_channel_id("https://t.me/nelstores"), "@nelstores")
        self.assertEqual(bot._normalize_channel_id("@nelstores"), "@nelstores")
        self.assertEqual(bot._normalize_channel_id("-1001234567890"), "-1001234567890")
        self.assertEqual(bot._normalize_channel_id(""), "")

        order = await self._create_order("ORD-STANDALONE-001")
        invoice_posted = asyncio.Event()

        async def fake_send_photo(**kwargs):
            invoice_posted.set()
            return SimpleNamespace(chat_id=kwargs["chat_id"], message_id=555)

        fake_bot = SimpleNamespace(
            send_photo=AsyncMock(side_effect=fake_send_photo),
            send_message=AsyncMock(return_value=SimpleNamespace(chat_id=1180922593, message_id=556)),
            delete_message=AsyncMock(),
            pin_chat_message=AsyncMock(),
        )
        bot._app = None
        bot._standalone_bot = fake_bot

        await bot.execute_order_fulfillment("ORD-STANDALONE-001", order, send_notification=True)
        await asyncio.wait_for(invoice_posted.wait(), timeout=3.0)
        # Ensure background task set drains cleanly after completion
        await asyncio.sleep(0.05)
        self.assertEqual(len(bot._background_tasks), 0)
        fake_bot.send_photo.assert_awaited_once()
        self.assertEqual(fake_bot.send_photo.await_args.kwargs["chat_id"], "@nelstores")

    async def test_send_channel_invoice_records_message_id_in_orders_table(self) -> None:
        """Successful channel invoice post must persist channel_invoice_msg_id on the order row."""
        order = await self._create_order("ORD-PERSIST-001")
        fake_bot = SimpleNamespace(
            send_photo=AsyncMock(return_value=SimpleNamespace(chat_id="@nelstores", message_id=4321)),
            send_message=AsyncMock(),
        )
        bot._app = SimpleNamespace(bot=fake_bot)

        ok, err = await bot._send_channel_invoice("ORD-PERSIST-001", order)
        self.assertTrue(ok)
        self.assertEqual(err, "")

        updated = await db.get_order_by_ref_async("ORD-PERSIST-001")
        self.assertIsNotNone(updated)
        self.assertEqual(updated["channel_invoice_msg_id"], 4321)

    async def test_cmd_invoice_resends_completed_order_and_guards_duplicates(self) -> None:
        """Owner can post missing invoice via /invoice <ref>, non-admin is rejected, duplicate requires force."""
        order = await self._create_order("ORD-20261207-E36C30")
        await db.update_order_fulfillment_async("ORD-20261207-E36C30", "<code>acc:pass</code>")

        fake_bot = SimpleNamespace(
            send_photo=AsyncMock(return_value=SimpleNamespace(chat_id="@nelstores", message_id=8801)),
            send_message=AsyncMock(),
        )
        bot._app = SimpleNamespace(bot=fake_bot)

        # Non-admin must be rejected
        non_admin_msg = SimpleNamespace(reply_text=AsyncMock())
        non_admin_update = SimpleNamespace(
            effective_user=SimpleNamespace(id=12345, username="buyer", full_name="Buyer"),
            message=non_admin_msg,
        )
        await bot.cmd_invoice(non_admin_update, SimpleNamespace(args=["ORD-20261207-E36C30"], user_data={}))
        fake_bot.send_photo.assert_not_awaited()
        self.assertIn("bukan owner", non_admin_msg.reply_text.await_args.args[0].lower())

        # Admin resends missing invoice for already-COMPLETED order
        admin_msg = SimpleNamespace(reply_text=AsyncMock())
        admin_update = SimpleNamespace(
            effective_user=SimpleNamespace(id=config.ADMIN_TELEGRAM_ID, username="owner", full_name="Owner"),
            message=admin_msg,
        )
        await bot.cmd_invoice(admin_update, SimpleNamespace(args=["ORD-20261207-E36C30"], user_data={}))
        fake_bot.send_photo.assert_awaited_once()
        self.assertIn("berhasil", admin_msg.reply_text.await_args.args[0].lower())

        # Second call without force should not double-post
        admin_msg2 = SimpleNamespace(reply_text=AsyncMock())
        admin_update2 = SimpleNamespace(
            effective_user=SimpleNamespace(id=config.ADMIN_TELEGRAM_ID, username="owner", full_name="Owner"),
            message=admin_msg2,
        )
        await bot.cmd_invoice(admin_update2, SimpleNamespace(args=["ORD-20261207-E36C30"], user_data={}))
        self.assertEqual(fake_bot.send_photo.await_count, 1)
        self.assertIn("force", admin_msg2.reply_text.await_args.args[0].lower())

        # Call with force allows intentional repost
        admin_msg3 = SimpleNamespace(reply_text=AsyncMock())
        admin_update3 = SimpleNamespace(
            effective_user=SimpleNamespace(id=config.ADMIN_TELEGRAM_ID, username="owner", full_name="Owner"),
            message=admin_msg3,
        )
        await bot.cmd_invoice(admin_update3, SimpleNamespace(args=["ORD-20261207-E36C30", "force"], user_data={}))
        self.assertEqual(fake_bot.send_photo.await_count, 2)

    async def test_cmd_invoice_lists_recent_paid_orders_and_callback_posts_invoice(self) -> None:
        """Running /invoice without args lists recent paid orders with 1-click admin_inv callback buttons."""
        await self._create_order("ORD-20261207-E36C30")
        await db.update_order_fulfillment_async("ORD-20261207-E36C30", "<code>acc:pass</code>")

        fake_bot = SimpleNamespace(
            send_photo=AsyncMock(return_value=SimpleNamespace(chat_id="@nelstores", message_id=9901)),
            send_message=AsyncMock(),
        )
        bot._app = SimpleNamespace(bot=fake_bot)

        admin_msg = SimpleNamespace(reply_text=AsyncMock())
        admin_update = SimpleNamespace(
            effective_user=SimpleNamespace(id=config.ADMIN_TELEGRAM_ID, username="owner", full_name="Owner"),
            message=admin_msg,
        )
        await bot.cmd_invoice(admin_update, SimpleNamespace(args=[], user_data={}))
        admin_msg.reply_text.assert_awaited_once()
        list_text = admin_msg.reply_text.await_args.args[0]
        reply_markup = admin_msg.reply_text.await_args.kwargs["reply_markup"]
        self.assertIn("ORD-20261207-E36C30", list_text)
        callback_datas = [btn.callback_data for row in reply_markup.inline_keyboard for btn in row]
        self.assertIn("admin_inv:ORD-20261207-E36C30", callback_datas)

        # Clicking the callback posts the invoice to @nelstores
        query = SimpleNamespace(
            data="admin_inv:ORD-20261207-E36C30",
            answer=AsyncMock(),
            message=SimpleNamespace(reply_text=AsyncMock(), chat_id=config.ADMIN_TELEGRAM_ID, text="", caption="", photo=[]),
            edit_message_text=AsyncMock(),
            bot=fake_bot,
        )
        cb_update = SimpleNamespace(
            callback_query=query,
            effective_user=SimpleNamespace(id=config.ADMIN_TELEGRAM_ID, username="owner", full_name="Owner"),
            effective_chat=SimpleNamespace(id=config.ADMIN_TELEGRAM_ID),
        )
        await bot.callback_handler(cb_update, SimpleNamespace(bot=fake_bot, user_data={}))
        fake_bot.send_photo.assert_awaited_once()
        updated = await db.get_order_by_ref_async("ORD-20261207-E36C30")
        self.assertEqual(updated["channel_invoice_msg_id"], 9901)


if __name__ == "__main__":
    unittest.main()
