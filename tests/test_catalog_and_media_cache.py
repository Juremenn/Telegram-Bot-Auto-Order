import os
import tempfile
import unittest
from unittest.mock import patch

import config
import database as db


class TestCatalogAndMediaCache(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.orig_db_path = config.DB_PATH
        config.DB_PATH = os.path.join(self.tmp_dir.name, "cache_test.db")
        await db.init_db_async()

    async def asyncTearDown(self) -> None:
        await db.close_db_async()
        config.DB_PATH = self.orig_db_path
        self.tmp_dir.cleanup()

    async def test_media_cache_persists_across_reconnect(self) -> None:
        await db.set_media_cache_async("menu_banner", "AgACAgUAAxkBAAI_TEST", 12345.0)
        await db.close_db_async()

        cached = await db.get_media_cache_async("menu_banner")
        self.assertIsNotNone(cached)
        self.assertEqual(cached["file_id"], "AgACAgUAAxkBAAI_TEST")
        self.assertEqual(cached["mtime"], 12345.0)

        # Update existing key preserves persistence
        await db.set_media_cache_async("menu_banner", "AgACAgUAAxkBAAI_UPDATED", 67890.0)
        await db.close_db_async()
        cached_updated = await db.get_media_cache_async("menu_banner")
        self.assertIsNotNone(cached_updated)
        self.assertEqual(cached_updated["file_id"], "AgACAgUAAxkBAAI_UPDATED")
        self.assertEqual(cached_updated["mtime"], 67890.0)

    async def test_catalog_cache_hits_ram_and_invalidates_on_mutations(self) -> None:
        # Populate RAM cache
        prods1 = await db.get_all_products_async()
        self.assertGreater(len(prods1), 0)
        self.assertIsNotNone(db._catalog_cache)
        first_id = prods1[0]["id"]

        # Subsequent reads must serve from RAM without querying SQLite
        with (
            patch.object(db, "_fetch_all", side_effect=AssertionError("DB SELECT should not run on cache hit")),
            patch.object(db, "_fetch_one", side_effect=AssertionError("DB SELECT should not run on cache hit")),
        ):
            prods2 = await db.get_all_products_async()
            in_stock = await db.get_all_products_async(only_in_stock=True)
            prod = await db.get_product_async(first_id)

        self.assertEqual(len(prods2), len(prods1))
        self.assertGreater(len(in_stock), 0)
        self.assertIsNotNone(prod)
        self.assertEqual(prod["id"], first_id)

        # Returned dicts should be shallow copies so caller mutation doesn't corrupt cache
        prod["price"] = -123
        prod_clean = await db.get_product_async(first_id)
        self.assertNotEqual(prod_clean["price"], -123)

        # Price update invalidates & reloads 99999
        await db.update_product_price_async(first_id, 99999)
        self.assertIsNone(db._catalog_cache)
        updated = await db.get_product_async(first_id)
        self.assertIsNotNone(updated)
        self.assertEqual(updated["price"], 99999)

        # Stock reservation & release also invalidate _catalog_cache
        await db.upsert_user_async(555001, "stockbuyer", "Stock Buyer")
        user_id = await db.get_user_db_id_async(555001)
        limited_id = await db.add_product_async("Limited Item", "Desc", 10000, stock=0)
        await db.add_stock_items_async(limited_id, ["KEY-1", "KEY-2"])

        p_before = await db.get_product_async(limited_id)
        self.assertEqual(p_before["stock"], 2)
        self.assertIsNotNone(db._catalog_cache)

        order_id = await db.create_order_async("ORD-CACHE-1", user_id, limited_id, 1, 10000)
        reserved = await db.reserve_stock_for_order_async(limited_id, order_id, qty=1)
        self.assertTrue(reserved)
        self.assertIsNone(db._catalog_cache)

        p_reserved = await db.get_product_async(limited_id)
        self.assertEqual(p_reserved["stock"], 1)

        await db.release_order_stock_async("ORD-CACHE-1")
        self.assertIsNone(db._catalog_cache)

        p_released = await db.get_product_async(limited_id)
        self.assertEqual(p_released["stock"], 2)

    async def test_user_is_active_toggles_and_reactivates_on_upsert(self) -> None:
        await db.upsert_user_async(777001, "alpha", "Alpha")
        await db.upsert_user_async(777002, "beta", "Beta")
        self.assertEqual(await db.get_active_user_count_async(), 2)

        await db.mark_users_inactive_async([777001])
        self.assertEqual(await db.get_active_user_count_async(), 1)
        active_users = await db.get_all_active_users_async()
        self.assertEqual([u["telegram_id"] for u in active_users], [777002])

        # Verify after_user_id cursor pagination works
        first_active_id = active_users[0]["id"]
        self.assertEqual(await db.get_all_active_users_async(after_user_id=first_active_id), [])

        # Re-upserting reactivates user (is_active == 1)
        await db.upsert_user_async(777001, "alpha_new", "Alpha New")
        self.assertEqual(await db.get_active_user_count_async(), 2)
        active_after = await db.get_all_active_users_async()
        user_777001 = next((u for u in active_after if u["telegram_id"] == 777001), None)
        self.assertIsNotNone(user_777001)
        self.assertEqual(user_777001["is_active"], 1)

    async def test_broadcast_jobs_crud_lifecycle(self) -> None:
        job_id = await db.create_broadcast_job_async(admin_id=999001, message_text="Halo promo!", total_users=100)
        self.assertGreater(job_id, 0)

        job = await db.get_broadcast_job_async(job_id)
        self.assertIsNotNone(job)
        self.assertEqual(job["admin_id"], 999001)
        self.assertEqual(job["message_text"], "Halo promo!")
        self.assertEqual(job["status"], "RUNNING")
        self.assertEqual(job["total_users"], 100)
        self.assertEqual(job["last_user_id"], 0)
        self.assertEqual(job["sent_count"], 0)
        self.assertEqual(job["fail_count"], 0)
        self.assertIsNone(job["finished_at"])

        running = await db.get_running_broadcast_jobs_async()
        self.assertEqual([j["id"] for j in running], [job_id])

        await db.update_broadcast_checkpoint_async(job_id, last_user_id=42, sent_count=40, fail_count=2)
        job_mid = await db.get_broadcast_job_async(job_id)
        self.assertEqual(job_mid["last_user_id"], 42)
        self.assertEqual(job_mid["sent_count"], 40)
        self.assertEqual(job_mid["fail_count"], 2)

        await db.finish_broadcast_job_async(
            job_id, status="COMPLETED", last_user_id=100, sent_count=95, fail_count=5
        )
        job_done = await db.get_broadcast_job_async(job_id)
        self.assertEqual(job_done["status"], "COMPLETED")
        self.assertEqual(job_done["last_user_id"], 100)
        self.assertEqual(job_done["sent_count"], 95)
        self.assertEqual(job_done["fail_count"], 5)
        self.assertIsNotNone(job_done["finished_at"])

        self.assertEqual(await db.get_running_broadcast_jobs_async(), [])


if __name__ == "__main__":
    unittest.main()
