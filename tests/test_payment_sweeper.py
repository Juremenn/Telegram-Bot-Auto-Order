from datetime import datetime, timedelta, timezone
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram import InlineKeyboardMarkup

import bot
import config
import database as db
import webhook


class TestPaymentSweeperAndAsyncCallers(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.orig_db_path = config.DB_PATH
        config.DB_PATH = os.path.join(self.tmp_dir.name, "sweeper_test.db")
        await db.init_db_async()

    async def asyncTearDown(self) -> None:
        await db.close_db_async()
        config.DB_PATH = self.orig_db_path
        self.tmp_dir.cleanup()

    async def test_sweep_pending_orders_processes_paid_once(self) -> None:
        await db.upsert_user_async(100001, "buyer1", "Buyer One")
        user_db_id = await db.get_user_db_id_async(100001)
        products = await db.get_all_products_async()
        prod = products[0]

        order_ref = "ORD-SWEEP-PAID-1"
        await db.create_order_async(
            order_ref=order_ref,
            user_id=user_db_id,
            product_id=prod["id"],
            qty=1,
            base_amount=prod["price"],
        )
        await db.update_order_paykita_async(
            order_ref=order_ref,
            paykita_id="pk_sweep_1",
            final_amount=prod["price"] + 123,
            qris_data="000201QRIS",
            checkout_url="https://example.com/pay",
            payment_info="{}",
        )
        await db.update_order_telegram_msg_async(order_ref, chat_id=100001, message_id=555)

        with (
            patch.object(bot.paykita, "get_order_status", AsyncMock(return_value={"status": "PAID"})) as mock_status,
            patch.object(bot, "execute_order_fulfillment", AsyncMock(return_value="AKUN_OK")) as mock_fulfill,
            patch.object(bot, "_send_paid_receipt_to_user", AsyncMock()) as mock_receipt,
        ):
            await bot._sweep_pending_orders_once()

        mock_status.assert_awaited_once_with("pk_sweep_1")
        mock_fulfill.assert_awaited_once()
        mock_receipt.assert_awaited_once()

    async def test_sweep_pending_orders_expires_stale_order_and_releases_stock(self) -> None:
        await db.upsert_user_async(100002, "buyer2", "Buyer Two")
        user_db_id = await db.get_user_db_id_async(100002)
        pid = await db.add_product_async("Limited Sweeper Item", "Desc", 20000, stock=0)
        await db.add_stock_items_async(pid, ["ACC-1", "ACC-2"])

        order_ref = "ORD-SWEEP-EXP-1"
        order_id = await db.create_order_async(
            order_ref=order_ref,
            user_id=user_db_id,
            product_id=pid,
            qty=1,
            base_amount=20000,
        )
        reserved = await db.reserve_stock_for_order_async(pid, order_id, qty=1)
        self.assertTrue(reserved)
        self.assertEqual((await db.get_product_async(pid))["stock"], 1)

        await db.update_order_paykita_async(
            order_ref=order_ref,
            paykita_id="pk_stale_1",
            final_amount=20100,
            qris_data="000201QRIS",
            checkout_url="https://example.com/pay",
            payment_info="{}",
        )
        stale_ts = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        conn = await db.get_async_conn()
        async with conn.execute(
            "UPDATE orders SET created_at = ? WHERE order_ref = ?",
            (stale_ts, order_ref),
        ):
            pass
        await conn.commit()

        with patch.object(
            bot.paykita,
            "get_order_status",
            side_effect=AssertionError("PayKita should not be queried for already-expired order"),
        ):
            await bot._sweep_pending_orders_once()

        order_after = await db.get_order_by_ref_async(order_ref)
        self.assertIsNotNone(order_after)
        self.assertEqual(order_after["status"], "EXPIRED")
        prod_after = await db.get_product_async(pid)
        self.assertEqual(prod_after["stock"], 2)
        self.assertEqual(len(await db.get_available_stock_items_async(pid)), 2)

    async def test_menu_photo_persists_file_id_in_media_cache_and_reuses_after_ram_clear(self) -> None:
        img_path = os.path.join(self.tmp_dir.name, "menu.png")
        raw_bytes = b"fake-menu-png-payload"
        with open(img_path, "wb") as f:
            f.write(raw_bytes)

        saved_cache = dict(bot._menu_photo_cache)
        try:
            bot._menu_photo_cache.clear()
            bot._menu_photo_cache.update({"mtime": None, "bytes": None, "file_id": None})

            calls: list[dict] = []

            async def fake_reply_photo(**kwargs):
                calls.append(dict(kwargs))
                return SimpleNamespace(photo=[SimpleNamespace(file_id="PERSISTED_FID_999")])

            msg = SimpleNamespace(reply_photo=AsyncMock(side_effect=fake_reply_photo))
            markup = InlineKeyboardMarkup([])

            with patch.object(bot, "MENU_IMAGE_PATH", img_path):
                ok1 = await bot._send_menu_photo(
                    msg,
                    text="Menu 1",
                    reply_markup=markup,
                    chat_id=12345,
                )
                self.assertTrue(ok1)
                self.assertIsInstance(calls[0]["photo"], bytes)

                cached = await db.get_media_cache_async("menu_banner")
                self.assertIsNotNone(cached)
                self.assertEqual(cached["file_id"], "PERSISTED_FID_999")

                # Clear RAM cache completely to simulate restart
                bot._menu_photo_cache.clear()

                with patch.object(
                    bot,
                    "_read_file_bytes",
                    side_effect=AssertionError("Should reuse persisted file_id instead of reading disk bytes"),
                ):
                    ok2 = await bot._send_menu_photo(
                        msg,
                        text="Menu 2",
                        reply_markup=markup,
                        chat_id=12345,
                    )

            self.assertTrue(ok2)
            self.assertEqual(len(calls), 2)
            self.assertEqual(calls[1]["photo"], "PERSISTED_FID_999")
        finally:
            bot._menu_photo_cache.clear()
            bot._menu_photo_cache.update(saved_cache)

    async def test_webhook_process_event_uses_async_db_and_triggers_fulfillment(self) -> None:
        await db.upsert_user_async(100003, "whbuyer", "WH Buyer")
        user_db_id = await db.get_user_db_id_async(100003)
        prod = (await db.get_all_products_async())[0]

        order_ref = "ORD-WH-1"
        await db.create_order_async(
            order_ref=order_ref,
            user_id=user_db_id,
            product_id=prod["id"],
            qty=1,
            base_amount=prod["price"],
        )
        await db.update_order_paykita_async(
            order_ref=order_ref,
            paykita_id="pk_wh_1",
            final_amount=prod["price"] + 50,
            qris_data="000201WH",
            checkout_url="https://example.com/wh",
            payment_info="{}",
        )

        with (
            patch.object(webhook.db, "get_order_by_ref", side_effect=AssertionError("Sync DB call forbidden in async webhook")),
            patch.object(webhook.db, "get_order_by_paykita_id", side_effect=AssertionError("Sync DB call forbidden in async webhook")),
            patch.object(webhook, "_run_fulfillment", AsyncMock()) as mock_fulfill,
        ):
            await webhook._process_webhook_event(
                {
                    "event": "order.paid",
                    "data": {
                        "reference": "ORD-WH-1",
                        "order_id": "pk_wh_1",
                        "status": "paid",
                    },
                }
            )

        mock_fulfill.assert_awaited_once()
        args, _ = mock_fulfill.await_args
        self.assertEqual(args[0], "ORD-WH-1")
        self.assertEqual(args[1]["paykita_id"], "pk_wh_1")

    async def test_sweep_single_pending_order_skips_receipt_if_already_claimed_or_completed(self) -> None:
        await db.upsert_user_async(100004, "racebuyer", "Race Buyer")
        user_db_id = await db.get_user_db_id_async(100004)
        prod = (await db.get_all_products_async())[0]

        # Case 1: Order already COMPLETED before sweeper runs fulfillment
        order_ref_done = "ORD-RACE-DONE"
        await db.create_order_async(
            order_ref=order_ref_done,
            user_id=user_db_id,
            product_id=prod["id"],
            qty=1,
            base_amount=prod["price"],
        )
        await db.update_order_paykita_async(
            order_ref=order_ref_done,
            paykita_id="pk_race_done",
            final_amount=prod["price"],
            qris_data="000201",
            checkout_url="https://example.com/pay",
            payment_info="{}",
        )
        await db.update_order_fulfillment_async(order_ref_done, "ALREADY_DELIVERED")
        completed_order = await db.get_order_by_ref_async(order_ref_done)

        import asyncio
        sem = asyncio.Semaphore(5)
        with (
            patch.object(bot.paykita, "get_order_status", AsyncMock(return_value={"status": "PAID"})),
            patch.object(bot, "_send_paid_receipt_to_user", AsyncMock()) as mock_receipt_1,
        ):
            await bot._sweep_single_pending_order(completed_order, sem, config.ORDER_EXPIRY_MINUTES * 60)
        mock_receipt_1.assert_not_awaited()

        # Case 2: Order looks PENDING initially, but webhook wins atomic claim (mark_order_processing_if_pending_async -> False)
        order_ref_race = "ORD-RACE-CLAIM"
        await db.create_order_async(
            order_ref=order_ref_race,
            user_id=user_db_id,
            product_id=prod["id"],
            qty=1,
            base_amount=prod["price"],
        )
        await db.update_order_paykita_async(
            order_ref=order_ref_race,
            paykita_id="pk_race_claim",
            final_amount=prod["price"],
            qris_data="000201",
            checkout_url="https://example.com/pay",
            payment_info="{}",
        )
        pending_order = await db.get_order_by_ref_async(order_ref_race)

        with (
            patch.object(bot.paykita, "get_order_status", AsyncMock(return_value={"status": "PAID"})),
            patch.object(bot.db, "mark_order_processing_if_pending_async", AsyncMock(return_value=False)),
            patch.object(bot, "_send_paid_receipt_to_user", AsyncMock()) as mock_receipt_2,
        ):
            await bot._sweep_single_pending_order(pending_order, sem, config.ORDER_EXPIRY_MINUTES * 60)
        mock_receipt_2.assert_not_awaited()

    async def test_send_menu_photo_without_initialized_db_leaves_async_conn_none(self) -> None:
        await db.close_db_async()
        self.assertIsNone(db._async_conn)

        img_path = os.path.join(self.tmp_dir.name, "menu_no_db.png")
        with open(img_path, "wb") as f:
            f.write(b"fake-png-no-db")

        saved_cache = dict(bot._menu_photo_cache)
        try:
            bot._menu_photo_cache.clear()
            bot._menu_photo_cache.update({"mtime": None, "bytes": None, "file_id": None})

            msg = SimpleNamespace(
                reply_photo=AsyncMock(
                    return_value=SimpleNamespace(photo=[SimpleNamespace(file_id="FID_NO_DB")])
                )
            )
            with patch.object(bot, "MENU_IMAGE_PATH", img_path):
                ok = await bot._send_menu_photo(
                    msg,
                    text="Menu",
                    reply_markup=InlineKeyboardMarkup([]),
                    chat_id=12345,
                )

            self.assertTrue(ok)
            self.assertIsNone(db._async_conn)
        finally:
            bot._menu_photo_cache.clear()
            bot._menu_photo_cache.update(saved_cache)


if __name__ == "__main__":
    unittest.main()
