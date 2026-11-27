import asyncio
import os
import tempfile
import unittest

import config
import database as db


class TestAsyncDatabase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.orig_db_path = config.DB_PATH
        config.DB_PATH = os.path.join(self.tmp_dir.name, "async_test.db")
        await db.init_db_async()

    async def asyncTearDown(self) -> None:
        await db.close_db_async()
        config.DB_PATH = self.orig_db_path
        self.tmp_dir.cleanup()

    async def test_wal_and_pragmas_configured(self) -> None:
        conn = await db.get_async_conn()
        async with conn.execute("PRAGMA journal_mode") as cur:
            jm = (await cur.fetchone())[0]
        async with conn.execute("PRAGMA synchronous") as cur:
            sync = (await cur.fetchone())[0]
        async with conn.execute("PRAGMA temp_store") as cur:
            temp_store = (await cur.fetchone())[0]
        async with conn.execute("PRAGMA foreign_keys") as cur:
            fk = (await cur.fetchone())[0]
        async with conn.execute("PRAGMA busy_timeout") as cur:
            busy_timeout = (await cur.fetchone())[0]
        async with conn.execute("PRAGMA mmap_size") as cur:
            mmap_size = (await cur.fetchone())[0]
        async with conn.execute("PRAGMA cache_size") as cur:
            cache_size = (await cur.fetchone())[0]

        self.assertEqual(str(jm).lower(), "wal")
        self.assertEqual(int(sync), 1)          # NORMAL = 1
        self.assertEqual(int(temp_store), 2)    # MEMORY = 2
        self.assertEqual(int(fk), 1)
        self.assertEqual(int(busy_timeout), 5000)
        self.assertEqual(int(mmap_size), 67108864)
        self.assertEqual(int(cache_size), -16000)

    async def test_run_write_rolls_back_on_exception_and_cancelled_error(self) -> None:
        async def fail_with_exception(conn) -> None:
            await db._exec_write(
                conn,
                "INSERT INTO users (telegram_id, username, full_name) VALUES (?, ?, ?)",
                (70001, "fail_exc", "Fail Exc"),
            )
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            await db._run_write(fail_with_exception)
        self.assertEqual(await db.get_user_count_async(), 0)

        async def fail_with_cancel(conn) -> None:
            await db._exec_write(
                conn,
                "INSERT INTO users (telegram_id, username, full_name) VALUES (?, ?, ?)",
                (70002, "fail_cancel", "Fail Cancel"),
            )
            raise asyncio.CancelledError()

        with self.assertRaises(asyncio.CancelledError):
            await db._run_write(fail_with_cancel)
        self.assertEqual(await db.get_user_count_async(), 0)

        await db.upsert_user_async(70003, "clean_user", "Clean User")
        self.assertEqual(await db.get_user_count_async(), 1)
        self.assertIsNone(await db.get_user_db_id_async(70001))
        self.assertIsNone(await db.get_user_db_id_async(70002))
        self.assertIsNotNone(await db.get_user_db_id_async(70003))

    async def test_persistent_connection_reused_within_loop(self) -> None:
        conn1 = await db.get_async_conn()
        conn2 = await db.get_async_conn()
        self.assertIs(conn1, conn2)

        await db.close_db_async()
        self.assertIsNone(db._async_conn)

        conn3 = await db.get_async_conn()
        self.assertIsNot(conn1, conn3)

    async def test_concurrent_writes_no_database_locked(self) -> None:
        async def write_user(idx: int) -> None:
            await db.upsert_user_async(10000 + idx, f"user_{idx}", f"User {idx}")

        await asyncio.gather(*(write_user(i) for i in range(50)))
        cnt = await db.get_user_count_async()
        self.assertEqual(cnt, 50)

    async def test_async_order_and_stock_lifecycle(self) -> None:
        await db.upsert_user_async(88001, "buyer", "Buyer One")
        user_id = await db.get_user_db_id_async(88001)
        self.assertIsNotNone(user_id)

        product_id = await db.add_product_async("Test Item", "Desc", 15000, stock=0)
        added = await db.add_stock_items_async(product_id, ["ACC-1", "ACC-2"])
        self.assertEqual(added, 2)

        prod = await db.get_product_async(product_id)
        self.assertIsNotNone(prod)
        self.assertEqual(prod["stock"], 2)

        order_id = await db.create_order_async("ORD-ASYNC-1", user_id, product_id, 1, 15000)
        self.assertGreater(order_id, 0)

        reserved = await db.reserve_stock_for_order_async(product_id, order_id, qty=1)
        self.assertTrue(reserved)

        prod_after_reserve = await db.get_product_async(product_id)
        self.assertEqual(prod_after_reserve["stock"], 1)

        first_claim = await db.mark_order_processing_if_pending_async("ORD-ASYNC-1")
        second_claim = await db.mark_order_processing_if_pending_async("ORD-ASYNC-1")
        self.assertTrue(first_claim)
        self.assertFalse(second_claim)

        items = await db.claim_reserved_stock_items_async(product_id, order_id, qty=1)
        self.assertEqual(items, ["ACC-1"])

        await db.update_order_fulfillment_async("ORD-ASYNC-1", items[0])
        order = await db.get_order_by_ref_async("ORD-ASYNC-1")
        self.assertIsNotNone(order)
        self.assertEqual(order["status"], "COMPLETED")
        self.assertEqual(order["fulfillment"], "ACC-1")

        avail_after = await db.get_available_stock_items_async(product_id)
        self.assertEqual([row["content"] for row in avail_after], ["ACC-2"])


if __name__ == "__main__":
    unittest.main()
