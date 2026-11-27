import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace

import bot
import config
import database as db
import webhook
from broadcaster import BroadcastManager
from outbound import PriorityOutboundLimiter


class _LoadFakeBot:
    def __init__(self, first_broadcast_event: asyncio.Event) -> None:
        self._first_broadcast_event = first_broadcast_event
        self.events: list[tuple[str, int]] = []
        self._msg_seq = 100

    async def send_message(self, **kwargs):
        chat_id = int(kwargs["chat_id"])
        text = str(kwargs.get("text", ""))
        self._msg_seq += 1
        kind = "broadcast" if "Promo Besar" in text else "tx"
        self.events.append((kind, chat_id))
        if kind == "broadcast":
            self._first_broadcast_event.set()
        return SimpleNamespace(chat_id=chat_id, message_id=self._msg_seq)

    async def edit_message_text(self, **kwargs):
        return SimpleNamespace(
            chat_id=kwargs.get("chat_id"),
            message_id=kwargs.get("message_id"),
        )

    async def delete_message(self, **kwargs):
        return True

    async def pin_chat_message(self, **kwargs):
        return True

    async def send_photo(self, **kwargs):
        chat_id = kwargs.get("chat_id")
        self._msg_seq += 1
        return SimpleNamespace(chat_id=chat_id, message_id=self._msg_seq)


class TestEndToEndLoad(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.orig_db_path = config.DB_PATH
        self.orig_admin_id = config.ADMIN_TELEGRAM_ID
        self.orig_force_sub = config.FORCE_SUB_CHANNEL
        self.orig_app = bot._app
        self.orig_limiter = bot._outbound_limiter
        self.orig_mgr = bot._broadcast_manager

        config.DB_PATH = os.path.join(self.tmp_dir.name, "e2e_load.db")
        config.ADMIN_TELEGRAM_ID = 999999
        config.FORCE_SUB_CHANNEL = ""
        await db.init_db_async()

    async def asyncTearDown(self) -> None:
        bot._app = self.orig_app
        bot._outbound_limiter = self.orig_limiter
        bot._broadcast_manager = self.orig_mgr
        await db.close_db_async()
        config.DB_PATH = self.orig_db_path
        config.ADMIN_TELEGRAM_ID = self.orig_admin_id
        config.FORCE_SUB_CHANNEL = self.orig_force_sub
        self.tmp_dir.cleanup()

    async def test_concurrent_broadcast_and_webhook_order_fulfillment(self) -> None:
        broadcast_tg_ids = set(range(10001, 10101))
        for tg_id in sorted(broadcast_tg_ids):
            await db.upsert_user_async(tg_id, f"buser_{tg_id}", f"Broadcast User {tg_id}")

        buyer_tg_ids = [20001, 20002, 20003]
        buyer_db_ids: dict[int, int] = {}
        for tg_id in buyer_tg_ids:
            await db.upsert_user_async(tg_id, f"buyer_{tg_id}", f"Buyer {tg_id}")
            buyer_db_ids[tg_id] = await db.get_user_db_id_async(tg_id)

        products = await db.get_all_products_async()
        self.assertGreater(len(products), 0)
        product_id = products[0]["id"]
        await db.add_stock_items_async(
            product_id,
            [f"email{i}@example.com:pass{i}" for i in range(1, 6)],
        )

        first_bcast_sent = asyncio.Event()
        fake_bot = _LoadFakeBot(first_bcast_sent)
        limiter = PriorityOutboundLimiter(
            broadcast_rate=60.0,
            min_rate=20.0,
            max_rate=80.0,
            max_concurrency=4,
        )
        await limiter.start()
        mgr = BroadcastManager(
            bot=fake_bot,
            limiter=limiter,
            checkpoint_interval=20,
            chunk_size=10,
            progress_interval=10.0,
        )

        spawned_tasks: list[asyncio.Task] = []

        def _track_task(coro):
            task = asyncio.create_task(coro)
            spawned_tasks.append(task)
            return task

        bot._app = SimpleNamespace(bot=fake_bot, create_task=_track_task)
        bot._outbound_limiter = limiter
        bot._broadcast_manager = mgr

        try:
            # 1. Start 100-user background broadcast (priority=1)
            job_id = await mgr.enqueue_and_start(
                admin_id=config.ADMIN_TELEGRAM_ID,
                text="<b>Promo Besar</b> — diskon hari ini!",
            )
            await asyncio.wait_for(first_bcast_sent.wait(), timeout=2.0)

            # 2. While broadcast is actively running, create 3 orders and trigger webhook PAID concurrently
            async def create_and_fulfill_order(idx: int, tg_id: int) -> str:
                order_ref = f"ORD-LOAD-{idx}"
                pk_id = f"pk_load_{idx}"
                order_id = await db.create_order_async(
                    order_ref=order_ref,
                    user_id=buyer_db_ids[tg_id],
                    product_id=product_id,
                    qty=1,
                    base_amount=25000,
                )
                reserved = await db.reserve_stock_for_order_async(product_id, order_id, 1)
                self.assertTrue(reserved)
                await db.update_order_paykita_async(order_ref, pk_id, 25000, "qris", "url", "{}")
                await db.update_order_telegram_msg_async(order_ref, tg_id, 500 + idx)

                await webhook._process_webhook_event(
                    {
                        "event": "order.paid",
                        "data": {
                            "order_id": pk_id,
                            "reference": order_ref,
                            "status": "paid",
                        },
                    }
                )
                return order_ref

            order_refs = await asyncio.gather(
                *(create_and_fulfill_order(i, tg_id) for i, tg_id in enumerate(buyer_tg_ids, start=1))
            )

            # Priority=0 orders must finish before the 100-user priority=1 broadcast finishes.
            self.assertTrue(mgr.is_running)

            for order_ref in order_refs:
                order = await db.get_order_by_ref_async(order_ref)
                self.assertIsNotNone(order)
                self.assertEqual(order["status"], "COMPLETED")
                self.assertTrue(order["fulfillment"])

            # 3. Wait for background broadcast to complete cleanly
            await asyncio.wait_for(mgr.wait_current_job(), timeout=10.0)

            job = await db.get_broadcast_job_async(job_id)
            self.assertIsNotNone(job)
            self.assertEqual(job["status"], "COMPLETED")
            # 100 broadcast users + 3 buyers are all active users in DB
            self.assertEqual(job["sent_count"], 103)
            self.assertEqual(job["fail_count"], 0)

            # Verify buyer receipt notifications preempted the tail of the broadcast queue
            tx_buyer_indices = [
                idx
                for idx, (kind, chat_id) in enumerate(fake_bot.events)
                if kind == "tx" and chat_id in buyer_tg_ids
            ]
            last_broadcast_index = max(
                idx
                for idx, (kind, _chat_id) in enumerate(fake_bot.events)
                if kind == "broadcast"
            )
            self.assertEqual(len(tx_buyer_indices), len(buyer_tg_ids))
            self.assertLess(max(tx_buyer_indices), last_broadcast_index)
        finally:
            if spawned_tasks:
                await asyncio.gather(*spawned_tasks, return_exceptions=True)
            await mgr.stop()
            await limiter.stop()


if __name__ == "__main__":
    unittest.main()
