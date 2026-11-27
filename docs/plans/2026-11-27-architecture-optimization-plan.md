# Telegram-Bot-Auto-Order Performance & Broadcast Optimization Implementation Plan

> **For Antigravity:** REQUIRED SUB-SKILL: Load executing-plans to implement this plan task-by-task.

**Goal:** Mengoptimalkan `Telegram-Bot-Auto-Order` menjadi arsitektur full non-blocking low-latency berbasis `aiosqlite` WAL, in-memory catalog & persistent media cache, CPU-offloaded image rendering, centralized payment sweeper, serta priority-aware broadcast engine yang tahan restart dan `RetryAfter`.

**Architecture:** Aplikasi berjalan dalam satu proses Python async (`bot.py` + embedded FastAPI/Uvicorn `webhook.py`) untuk VPS 2 vCPU / 2 GB RAM (`< 1.000` user). Seluruh handler menggunakan `concurrent_updates(True)` dengan pool `HTTPXRequest`, operasi Pillow/QRIS di-offload via `asyncio.to_thread`, akses SQLite diserialisasi aman lewat koneksi persisten `aiosqlite`, dan pengiriman broadcast dipisahkan ke lane prioritas rendah (`outbound.py` + `broadcaster.py`) dengan token bucket adaptif dan checkpoint SQLite.

**Tech Stack:** Python 3.12+, `python-telegram-bot[job-queue]>=20.8`, `aiosqlite>=0.20.0`, `httpx>=0.27.0`, `fastapi>=0.115.0`, `uvicorn[standard]>=0.30.6`, `Pillow>=10.0.0`, `qrcode[pil]>=8.0`, `unittest` (`IsolatedAsyncioTestCase`) / `pytest`.

**Path & Test Conventions:**
- Semua modul utama berada di root repository (`bot.py`, `database.py`, `paykita.py`, `webhook.py`, `outbound.py`, `broadcaster.py`).
- Semua test berada di `tests/test_*.py` menggunakan `unittest.IsolatedAsyncioTestCase` sehingga dapat dijalankan baik dengan `python -m unittest` maupun `pytest`.
- Pastikan environment Python memiliki dependencies di `requirements.txt` terpasang sebelum menjalankan full suite.

---

### Task 1: Quick Wins — Concurrency PTB, HTTPXRequest Pool, `/start` Latency & SQLite Indexes

**Files:**
- Modify: `database.py:121-125`
- Modify: `bot.py:210-226,529-533,3688-3698`
- Test: `tests/test_quick_wins.py`

**Step 1: Write the failing test**

Buat `tests/test_quick_wins.py`:

```python
import os
import sqlite3
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import config
import database as db


class TestQuickWins(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.orig_db_path = config.DB_PATH
        config.DB_PATH = os.path.join(self.tmp_dir.name, "test.db")
        db.init_db()

    def tearDown(self) -> None:
        config.DB_PATH = self.orig_db_path
        self.tmp_dir.cleanup()

    def test_orders_paykita_index_exists(self) -> None:
        conn = sqlite3.connect(config.DB_PATH)
        rows = conn.execute("PRAGMA index_list('orders')").fetchall()
        conn.close()
        index_names = {r[1] for r in rows}
        self.assertIn("idx_orders_paykita", index_names)
        self.assertIn("idx_orders_pending_status", index_names)


class TestMenuPhotoFallback(unittest.IsolatedAsyncioTestCase):
    async def test_effect_error_keeps_cached_file_id(self) -> None:
        import bot

        bot._menu_photo_cache["file_id"] = "VALID_FILE_ID_123"
        bot._menu_photo_cache["bytes"] = b"PNGDATA"
        bot._menu_photo_cache["mtime"] = 9999999999.0

        fake_msg = MagicMock()
        fake_msg.photo = [MagicMock(file_id="VALID_FILE_ID_123")]

        calls = []

        async def fake_reply_photo(**kwargs):
            calls.append(kwargs)
            if "message_effect_id" in kwargs:
                raise Exception("Bad Request: message_effect_id is invalid")
            return fake_msg

        bot_or_msg = MagicMock()
        bot_or_msg.reply_photo = AsyncMock(side_effect=fake_reply_photo)

        with patch.object(bot.os.path, "exists", return_value=True), \
             patch.object(bot.os.path, "getmtime", return_value=9999999999.0):
            ok = await bot._send_menu_photo(
                bot_or_msg,
                text="Menu",
                reply_markup=MagicMock(),
                chat_id=12345,
                effect_id="5104841245755180586",
            )

        self.assertTrue(ok)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1]["photo"], "VALID_FILE_ID_123")
        self.assertEqual(bot._menu_photo_cache["file_id"], "VALID_FILE_ID_123")
```

**Step 2: Run test to verify it fails**

Run: `python -m unittest tests/test_quick_wins.py -v`
Expected: FAIL (`AssertionError: 'idx_orders_paykita' not found` dan `calls[1]["photo"]` masih bytes karena `_menu_photo_cache["file_id"]` terhapus).

**Step 3: Write minimal implementation**

1. Di `database.py` (`init_db`, sekitar baris 121-125), tambahkan index:
```sql
CREATE INDEX IF NOT EXISTS idx_orders_paykita ON orders(paykita_id);
CREATE INDEX IF NOT EXISTS idx_orders_pending_status ON orders(status, created_at);
```
2. Di `bot.py`:
   - Di `_send_menu_photo()` (baris 209-226), pisahkan retry tanpa `effect_id` memakai `source` (`file_id`) yang sama sebelum menghapus `file_id` dan fallback ke `bytes`:
```python
    sent = None
    try:
        sent = await _dispatch(source, with_effect=True)
    except Exception as err:
        err_lower = str(err).lower()
        if effect_id and ("effect" in err_lower or isinstance(source, str)):
            try:
                sent = await _dispatch(source, with_effect=False)
            except Exception:
                sent = None
        if sent is None:
            _menu_photo_cache["file_id"] = None
            fallback_bytes = _menu_photo_cache.get("bytes")
            if fallback_bytes:
                try:
                    sent = await _dispatch(fallback_bytes, with_effect=False)
                except Exception:
                    return False
            else:
                return False
```
   - Di `cmd_start()` (baris 529-533), hapus blok `await context.bot.send_chat_action(chat_id=update.effective_chat.id, action=ChatAction.TYPING)` untuk menghilangkan 1 round-trip HTTP yang tidak perlu.
   - Di `create_application()` (baris 3688-3698), tambahkan `HTTPXRequest` pool dan `.concurrent_updates(True)`:
```python
from telegram.request import HTTPXRequest

    request = HTTPXRequest(
        connection_pool_size=32,
        pool_timeout=10.0,
        connect_timeout=10.0,
        read_timeout=20.0,
        write_timeout=20.0,
    )
    application = (
        Application.builder()
        .token(config.TELEGRAM_BOT_TOKEN)
        .request(request)
        .concurrent_updates(True)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
```

**Step 4: Run test to verify it passes**

Run: `python -m unittest tests/test_quick_wins.py -v`
Expected: PASS (2 tests OK).

**Step 5: Commit**

```bash
git add database.py bot.py tests/test_quick_wins.py
git commit -m "perf: enable concurrent updates, HTTPXRequest pool, DB indexes, and preserve menu file_id"
```

---

### Task 2: CPU-Bound Image Offloading (`asyncio.to_thread`) & Pre-Rendered Invoice Base Template

**Files:**
- Modify: `bot.py:288-303,2620-2623,3261-3340,3533-3542`
- Test: `tests/test_image_offload.py`

**Step 1: Write the failing test**

Buat `tests/test_image_offload.py`:

```python
import io
import unittest
from unittest.mock import patch

import bot


class TestImageOffload(unittest.IsolatedAsyncioTestCase):
    async def test_generate_qris_image_async_uses_to_thread(self) -> None:
        with patch("bot.asyncio.to_thread", wraps=bot.asyncio.to_thread) as spy:
            bio = await bot.generate_qris_image_async("00020101021126300014ID.CO.QRIS.WWW")
        self.assertEqual(spy.call_count, 1)
        self.assertIsInstance(bio, io.BytesIO)
        self.assertGreater(len(bio.getvalue()), 100)

    async def test_generate_invoice_image_async_caches_base_template(self) -> None:
        bot._INVOICE_BASE_TEMPLATE = None
        bio1 = await bot.generate_invoice_image_async(
            order_ref="ORD-001",
            product_name="Produk Demo",
            qty=1,
            total_amount=25000,
            buyer_name="@u***r",
            waktu_str="2026-11-27 15:00:00 WIB",
        )
        self.assertIsNotNone(bot._INVOICE_BASE_TEMPLATE)
        with patch.object(bot.ImageFilter, "GaussianBlur", side_effect=AssertionError("Blur called twice!")):
            bio2 = await bot.generate_invoice_image_async(
                order_ref="ORD-002",
                product_name="Produk Demo",
                qty=2,
                total_amount=50000,
                buyer_name="@u***r",
                waktu_str="2026-11-27 15:01:00 WIB",
            )
        self.assertGreater(len(bio1.getvalue()), 1000)
        self.assertGreater(len(bio2.getvalue()), 1000)
```

**Step 2: Run test to verify it fails**

Run: `python -m unittest tests/test_image_offload.py -v`
Expected: FAIL (`AttributeError: module 'bot' has no attribute 'generate_qris_image_async'`).

**Step 3: Write minimal implementation**

1. Di `bot.py`, ekstrak bagian statis pembuatan background meja + `GaussianBlur(14)` + kertas + notch di `generate_invoice_image()` menjadi `_get_invoice_base_template() -> Image.Image` yang menyimpan hasilnya di `_INVOICE_BASE_TEMPLATE` (global cache) dan mengembalikan `.copy()` untuk setiap struk.
2. Tambahkan wrapper async di `bot.py`:
```python
async def generate_qris_image_async(qris_string: str) -> io.BytesIO:
    return await asyncio.to_thread(generate_qris_image, qris_string)

async def generate_invoice_image_async(**kwargs) -> io.BytesIO:
    return await asyncio.to_thread(generate_invoice_image, **kwargs)
```
3. Perbarui call site di `bot.py`:
   - Baris 2622: `photo=await generate_qris_image_async(result.qris_data)`
   - Baris 3534: `photo_bio = await generate_invoice_image_async(...)`

**Step 4: Run test to verify it passes**

Run: `python -m unittest tests/test_image_offload.py -v`
Expected: PASS (2 tests OK).

**Step 5: Commit**

```bash
git add bot.py tests/test_image_offload.py
git commit -m "perf: offload QRIS and invoice Pillow rendering to thread pool with cached base template"
```

---

### Task 3: Tambah `aiosqlite`, Persistent Connection, Write Lock & PRAGMA Tuning (`database.py`)

**Files:**
- Modify: `requirements.txt`
- Modify: `database.py:1-150`
- Test: `tests/test_async_db.py`

**Step 1: Write the failing test**

Buat `tests/test_async_db.py`:

```python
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
        self.assertEqual(str(jm).lower(), "wal")
        self.assertEqual(int(sync), 1)  # NORMAL = 1

    async def test_concurrent_writes_no_database_locked(self) -> None:
        async def write_user(idx: int) -> None:
            await db.upsert_user_async(10000 + idx, f"user_{idx}", f"User {idx}")

        await asyncio.gather(*(write_user(i) for i in range(50)))
        cnt = await db.get_user_count_async()
        self.assertEqual(cnt, 50)
```

**Step 2: Run test to verify it fails**

Run: `python -m unittest tests/test_async_db.py -v`
Expected: FAIL (`AttributeError: module 'database' has no attribute 'init_db_async'`).

**Step 3: Write minimal implementation**

1. Tambahkan `aiosqlite>=0.20.0` di `requirements.txt` (dan pastikan terpasang di environment).
2. Di `database.py`, tambahkan engine async persisten:
   - `_async_conn: aiosqlite.Connection | None = None`
   - `_write_lock: asyncio.Lock | None = None` (di-bind per event loop aktif)
   - `get_async_conn() -> aiosqlite.Connection`: membuka koneksi sekali dengan `row_factory = aiosqlite.Row`, serta mengeksekusi PRAGMA:
     - `PRAGMA foreign_keys=ON`
     - `PRAGMA journal_mode=WAL`
     - `PRAGMA synchronous=NORMAL`
     - `PRAGMA busy_timeout=5000`
     - `PRAGMA temp_store=MEMORY`
     - `PRAGMA mmap_size=67108864`
     - `PRAGMA cache_size=-16000`
   - `init_db_async()`: memanggil `init_db()` (atau schema DDL async) + membuka koneksi persisten.
   - `close_db_async()`: menutup `_async_conn` dan mereset lock saat shutdown.
   - Tambahkan helper `_execute_write(fn)` dengan `async with _get_write_lock():` + commit, dan konversi bertahap helper utama (`upsert_user_async`, `get_user_count_async`, `get_user_db_id_async`, `get_all_active_users_async`, `create_order_async`, `mark_order_processing_if_pending_async`, `reserve_stock_for_order_async`, dll.) sambil mempertahankan alias sync jika ada caller transisional hingga Task 6 selesai.

**Step 4: Run test to verify it passes**

Run: `python -m unittest tests/test_async_db.py -v`
Expected: PASS (2 tests OK).

**Step 5: Commit**

```bash
git add requirements.txt database.py tests/test_async_db.py
git commit -m "feat(db): add persistent aiosqlite connection with write lock and WAL pragmas"
```

---

### Task 4: Schema Baru (`media_cache`, `users.is_active`, `broadcast_jobs`) & In-Memory Catalog Cache

**Files:**
- Modify: `database.py` (schema DDL di `init_db`, catalog cache + invalidation, helper `media_cache`, `set_user_active_async`, `broadcast_jobs` CRUD)
- Test: `tests/test_catalog_and_media_cache.py`

**Step 1: Write the failing test**

Buat `tests/test_catalog_and_media_cache.py`:

```python
import os
import tempfile
import unittest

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

    async def test_catalog_cache_invalidates_on_product_update(self) -> None:
        prods1 = await db.get_all_products_async()
        self.assertGreater(len(prods1), 0)
        first_id = prods1[0]["id"]

        await db.update_product_price_async(first_id, 99999)
        updated = await db.get_product_async(first_id)
        self.assertIsNotNone(updated)
        self.assertEqual(updated["price"], 99999)

    async def test_user_is_active_toggles(self) -> None:
        await db.upsert_user_async(777001, "alpha", "Alpha")
        await db.mark_users_inactive_async([777001])
        active_users = await db.get_all_active_users_async()
        self.assertNotIn(777001, [u["telegram_id"] for u in active_users])

        await db.upsert_user_async(777001, "alpha", "Alpha")
        active_users_after = await db.get_all_active_users_async()
        self.assertIn(777001, [u["telegram_id"] for u in active_users_after])
```

**Step 2: Run test to verify it fails**

Run: `python -m unittest tests/test_catalog_and_media_cache.py -v`
Expected: FAIL (`AttributeError: module 'database' has no attribute 'set_media_cache_async'`).

**Step 3: Write minimal implementation**

1. Di `database.py` `init_db()`:
   - Tambahkan migrasi `ALTER TABLE users ADD COLUMN is_active INTEGER NOT NULL DEFAULT 1` dan `ALTER TABLE users ADD COLUMN blocked_at TEXT` jika belum ada.
   - Tambahkan tabel:
     ```sql
     CREATE TABLE IF NOT EXISTS media_cache (
         key        TEXT PRIMARY KEY,
         file_id    TEXT NOT NULL,
         mtime      REAL,
         updated_at TEXT NOT NULL DEFAULT (datetime('now'))
     );
     CREATE TABLE IF NOT EXISTS broadcast_jobs (
         id           INTEGER PRIMARY KEY AUTOINCREMENT,
         admin_id     INTEGER NOT NULL,
         message_text TEXT NOT NULL,
         status       TEXT NOT NULL DEFAULT 'RUNNING', -- RUNNING | COMPLETED | CANCELLED
         last_user_id INTEGER NOT NULL DEFAULT 0,
         total_users  INTEGER NOT NULL DEFAULT 0,
         sent_count   INTEGER NOT NULL DEFAULT 0,
         fail_count   INTEGER NOT NULL DEFAULT 0,
         created_at   TEXT NOT NULL DEFAULT (datetime('now')),
         finished_at  TEXT
     );
     ```
2. Tambahkan `_catalog_cache: dict[int, dict] | None = None` dan `invalidate_catalog_cache()`:
   - `get_all_products_async(only_in_stock=False)` & `get_product_async(product_id, include_inactive=False)` membaca dari cache RAM (konversi `aiosqlite.Row` ke `dict` immutable-safe) dan mengisi ulang dari DB jika `_catalog_cache is None`.
   - Panggil `invalidate_catalog_cache()` pada seluruh mutator produk & stok (`add_product_async`, `update_product_*_async`, `delete_product_async`, `add_stock_items_async`, `reserve_stock_for_order_async`, `claim_reserved_stock_items_async`, `release_order_stock_async`, `sync_product_stock_count_async`).
3. Tambahkan `get_media_cache_async`, `set_media_cache_async`, `mark_users_inactive_async`, dan `upsert_user_async` (yang juga me-reset `is_active = 1, blocked_at = NULL`).

**Step 4: Run test to verify it passes**

Run: `python -m unittest tests/test_catalog_and_media_cache.py -v`
Expected: PASS (3 tests OK).

**Step 5: Commit**

```bash
git add database.py tests/test_catalog_and_media_cache.py
git commit -m "feat(db): add persistent media_cache, user is_active flag, broadcast_jobs, and catalog RAM cache"
```

---

### Task 5: Migrasi Caller `bot.py` & `webhook.py` ke Async DB + Centralized Payment Sweeper + Persistent Media Cache

**Files:**
- Modify: `bot.py` (`_get_menu_photo_source`, `_send_menu_photo`, semua pemanggil `db.*`, `_auto_check_payment` -> `_payment_sweeper_loop`, `post_init`, `post_shutdown`)
- Modify: `webhook.py` (gunakan helper async DB, reuse `_app.bot` saat embedded)
- Test: `tests/test_payment_sweeper.py`

**Step 1: Write the failing test**

Buat `tests/test_payment_sweeper.py`:

```python
import os
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import config
import database as db


class TestPaymentSweeper(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.orig_db_path = config.DB_PATH
        config.DB_PATH = os.path.join(self.tmp_dir.name, "sweeper.db")
        await db.init_db_async()

    async def asyncTearDown(self) -> None:
        await db.close_db_async()
        config.DB_PATH = self.orig_db_path
        self.tmp_dir.cleanup()

    async def test_sweep_pending_orders_processes_paid_once(self) -> None:
        import bot

        await db.upsert_user_async(55501, "buyer", "Buyer")
        uid = await db.get_user_db_id_async(55501)
        prods = await db.get_all_products_async()
        pid = prods[0]["id"]
        await db.create_order_async("ORD-SWEEP-1", uid, pid, 1, 25000)
        await db.update_order_paykita_async("ORD-SWEEP-1", "pk_1", 25000, "qris", "url", "{}")
        await db.update_order_telegram_msg_async("ORD-SWEEP-1", 55501, 999)

        with patch("bot.paykita.get_order_status", AsyncMock(return_value={"status": "PAID"})), \
             patch("bot.execute_order_fulfillment", AsyncMock(return_value="AKUN_OK")) as fulfill_mock, \
             patch("bot._send_paid_receipt_to_user", AsyncMock()):
            await bot._sweep_pending_orders_once()

        fulfill_mock.assert_awaited_once()
```

**Step 2: Run test to verify it fails**

Run: `python -m unittest tests/test_payment_sweeper.py -v`
Expected: FAIL (`AttributeError: module 'bot' has no attribute '_sweep_pending_orders_once'`).

**Step 3: Write minimal implementation**

1. Di `bot.py`:
   - Hubungkan `_get_menu_photo_source_async()` & `_send_menu_photo()` dengan `db.get_media_cache_async("menu_banner")` / `db.set_media_cache_async(...)` sehingga `file_id` persisten di SQLite.
   - Ganti pemanggilan `db.*` di seluruh async handler `bot.py` & `webhook.py` menjadi `await db.*_async(...)`.
   - Ganti spawn per-order `_auto_check_payment(...)` menjadi 1 task terpusat `_payment_sweeper_loop(application)` yang dijalankan di `post_init` dengan interval `12` detik:
     - Memanggil `_sweep_pending_orders_once()`:
       - Menandai order `PENDING` yang melewati `ORDER_EXPIRY_MINUTES` sebagai `EXPIRED` + `release_order_stock_async` dalam batch.
       - Untuk order `PENDING` yang masih aktif dan punya `paykita_id`, cek status ke `paykita.get_order_status` dengan `asyncio.Semaphore(5)` agar tidak membanjiri API PayKita.
       - Jika `PAID`, jalankan `execute_order_fulfillment` + `_send_paid_receipt_to_user`.
   - Di `post_init`, panggil `await db.init_db_async()`, dan di `post_shutdown`, hentikan task sweeper lalu panggil `await db.close_db_async()`.
2. Di `webhook.py`:
   - Ubah `_lifespan` agar memanggil `await db.init_db_async()` (jika belum aktif) dan `await db.close_db_async()` hanya bila running standalone (bukan embedded bersama `bot.py`).
   - Ubah `_process_webhook_event` memakai `await db.get_order_by_ref_async`, `await db.get_order_by_paykita_id_async`, `await db.update_order_status_async`, `await db.release_order_stock_async`.

**Step 4: Run test to verify it passes**

Run: `python -m unittest tests/test_payment_sweeper.py -v`
Expected: PASS.

**Step 5: Commit**

```bash
git add bot.py webhook.py database.py tests/test_payment_sweeper.py
git commit -m "refactor: switch handlers/webhook to async DB, persistent media cache, and centralized payment sweeper"
```

---

### Task 6: Priority Outbound Gate & Adaptive Rate Limiter (`outbound.py`)

**Files:**
- Create: `outbound.py`
- Test: `tests/test_outbound_limiter.py`

**Step 1: Write the failing test**

Buat `tests/test_outbound_limiter.py`:

```python
import asyncio
import unittest

from telegram.error import RetryAfter

from outbound import PriorityOutboundLimiter


class TestPriorityOutboundLimiter(unittest.IsolatedAsyncioTestCase):
    async def test_high_priority_executes_before_low_priority(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=50.0, max_concurrency=1)
        await limiter.start()
        order = []

        async def low_task(idx: int) -> None:
            await limiter.run(priority=1, coro_factory=lambda: self._record(order, f"low-{idx}"))

        async def high_task() -> None:
            await limiter.run(priority=0, coro_factory=lambda: self._record(order, "high"))

        t1 = asyncio.create_task(low_task(1))
        t2 = asyncio.create_task(low_task(2))
        await asyncio.sleep(0)
        t3 = asyncio.create_task(high_task())
        await asyncio.gather(t1, t2, t3)
        await limiter.stop()

        self.assertLess(order.index("high"), order.index("low-2"))

    async def test_retry_after_triggers_backoff_and_reduces_rate(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=24.0, min_rate=5.0)
        await limiter.start()
        attempts = 0

        async def flaky_call() -> str:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise RetryAfter(0.05)
            return "ok"

        res = await limiter.run(priority=1, coro_factory=flaky_call, retry_on_flood=True)
        await limiter.stop()
        self.assertEqual(res, "ok")
        self.assertEqual(attempts, 2)
        self.assertLess(limiter.current_broadcast_rate, 24.0)

    @staticmethod
    async def _record(log: list[str], label: str) -> None:
        log.append(label)
```

**Step 2: Run test to verify it fails**

Run: `python -m unittest tests/test_outbound_limiter.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'outbound'`).

**Step 3: Write minimal implementation**

Buat `outbound.py`:
- `PriorityOutboundLimiter`:
  - `asyncio.PriorityQueue()` menyimpan `(priority, seq, coro_factory, retry_on_flood, future)`.
  - Worker dispatcher mengambil item prioritas terkecil (`priority=0` selalu keluar sebelum `priority=1`).
  - Untuk `priority=1` (broadcast), token bucket menunggu `1.0 / current_broadcast_rate` (default `22.0` msg/sec, dibatasi `Semaphore(6)`) dan menghormati global pause event `_flood_resume_at` saat `RetryAfter` diterima.
  - Saat `RetryAfter(e.retry_after)`: set `_flood_resume_at = loop.time() + float(e.retry_after) + 0.3`, turunkan `current_broadcast_rate = max(min_rate, current_broadcast_rate * 0.6)`, dan re-try panggilan sekali lagi jika `retry_on_flood=True`.
  - Saat `priority=1` sukses tanpa error, naikkan perlahan `current_broadcast_rate = min(max_rate, current_broadcast_rate + 0.25)` (AIMD).
  - Untuk `priority=0` (transaksional), eksekusi langsung via `asyncio.create_task` tanpa delay token bucket broadcast (tetap aman jika `_flood_resume_at` belum lewat untuk `RetryAfter`).

**Step 4: Run test to verify it passes**

Run: `python -m unittest tests/test_outbound_limiter.py -v`
Expected: PASS (2 tests OK).

**Step 5: Commit**

```bash
git add outbound.py tests/test_outbound_limiter.py
git commit -m "feat: add PriorityOutboundLimiter with AIMD token bucket and RetryAfter pause"
```

---

### Task 7: Persistent Broadcast Engine (`broadcaster.py`) & Integrasi ke `bot.py`

**Files:**
- Create: `broadcaster.py`
- Modify: `bot.py:1575-1646,3560-3686` (`_handle_admin_broadcast_send`, `post_init`, `post_shutdown`)
- Test: `tests/test_broadcaster.py`

**Step 1: Write the failing test**

Buat `tests/test_broadcaster.py`:

```python
import os
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock

from telegram.error import BadRequest, Forbidden

import config
import database as db
from outbound import PriorityOutboundLimiter
from broadcaster import BroadcastManager


class TestBroadcaster(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.orig_db_path = config.DB_PATH
        config.DB_PATH = os.path.join(self.tmp_dir.name, "bcast.db")
        await db.init_db_async()
        for uid in (101, 102, 103):
            await db.upsert_user_async(uid, f"u{uid}", f"User {uid}")

    async def asyncTearDown(self) -> None:
        await db.close_db_async()
        config.DB_PATH = self.orig_db_path
        self.tmp_dir.cleanup()

    async def test_broadcast_marks_forbidden_inactive_and_completes_job(self) -> None:
        limiter = PriorityOutboundLimiter(broadcast_rate=100.0)
        await limiter.start()

        async def fake_send_message(chat_id: int, **kwargs):
            if chat_id == 102:
                raise Forbidden("Forbidden: bot was blocked by the user")
            if chat_id == 103 and kwargs.get("parse_mode"):
                raise BadRequest("Can't parse entities: unsupported start tag")
            return MagicMock(message_id=1)

        fake_bot = MagicMock()
        fake_bot.send_message = AsyncMock(side_effect=fake_send_message)

        mgr = BroadcastManager(bot=fake_bot, limiter=limiter, checkpoint_interval=2)
        job_id = await mgr.enqueue_and_start(admin_id=999, text="<b>Promo</b>")
        await mgr.wait_current_job()
        await limiter.stop()

        job = await db.get_broadcast_job_async(job_id)
        self.assertEqual(job["status"], "COMPLETED")
        self.assertEqual(job["sent_count"], 2)   # 101 + 103 (fallback plain text)
        self.assertEqual(job["fail_count"], 1)   # 102 blocked

        active = await db.get_all_active_users_async()
        self.assertEqual([u["telegram_id"] for u in active], [101, 103])
```

**Step 2: Run test to verify it fails**

Run: `python -m unittest tests/test_broadcaster.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'broadcaster'`).

**Step 3: Write minimal implementation**

1. Buat `broadcaster.py` dengan kelas `BroadcastManager`:
   - `enqueue_and_start(admin_id: int, text: str) -> int`: simpan job baru di `broadcast_jobs` (`status='RUNNING'`) lalu jalankan background task `_run_job(job_id)`.
   - `resume_pending_jobs()`: dipanggil saat `post_init` untuk melanjutkan job `RUNNING` dari `last_user_id` (`WHERE is_active = 1 AND id > ? ORDER BY id ASC`).
   - Di dalam `_run_job`:
     - Kirim setiap pesan via `limiter.run(priority=1, ..., retry_on_flood=True)`.
     - Tangani `Forbidden` atau `BadRequest("chat not found" / "user is deactivated")` → kumpulkan ke batch `inactive_ids` dan tandai `is_active = 0` di DB (tanpa fallback plain text).
     - Tangani `BadRequest("can't parse entities")` → fallback kirim plain text (tanpa `parse_mode`).
     - Update checkpoint (`last_user_id`, `sent_count`, `fail_count`) ke SQLite setiap `checkpoint_interval` (default 25 user) dan perbarui pesan progress admin setiap 4 detik.
     - Setelah selesai, update `status='COMPLETED'`, `finished_at=now`, flush `inactive_ids`, dan kirim laporan akhir ke `admin_id` lewat `priority=0`.
2. Di `bot.py`:
   - Inisialisasi shared `PriorityOutboundLimiter` & `BroadcastManager` di `post_init` (dan stop di `post_shutdown`).
   - Ubah `_handle_admin_broadcast_send()` agar langsung meng-enqueue ke `BroadcastManager` dan segera me-return handler.
   - Arahkan pengiriman notifikasi fulfillment (`send_payment_notification`, `_send_channel_invoice`) melewati `PriorityOutboundLimiter(priority=0)` jika aktif.

**Step 4: Run test to verify it passes**

Run: `python -m unittest tests/test_broadcaster.py -v`
Expected: PASS (1 test OK).

**Step 5: Commit**

```bash
git add broadcaster.py bot.py database.py tests/test_broadcaster.py
git commit -m "feat: add persistent BroadcastManager with auto-resume, Forbidden cleanup, and priority lane"
```

---

### Task 8: Verifikasi Menyeluruh & Simulasi Beban Akhir

**Files:**
- Create: `tests/test_end_to_end_load.py`

**Step 1: Write integration load test**

Buat `tests/test_end_to_end_load.py` yang menguji:
- Broadcast 100 user dummy berjalan di latar belakang sementara order baru + webhook fulfillment (`priority=0`) masuk di waktu bersamaan, memverifikasi order selesai sebelum broadcast tuntas dan tanpa error SQLite lock.

**Step 2: Run full test suite & syntax check**

Run:
```powershell
python -m compileall -q bot.py config.py database.py paykita.py webhook.py outbound.py broadcaster.py
python -m unittest discover -s tests -v
```
Expected: `compileall` exit code 0, seluruh test di `tests/` PASS tanpa error atau skip.

**Step 3: Commit**

```bash
git add tests/test_end_to_end_load.py
git commit -m "test: add end-to-end concurrent broadcast and order fulfillment verification"
```
