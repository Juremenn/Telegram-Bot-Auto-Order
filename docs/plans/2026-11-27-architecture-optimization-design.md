# Desain Arsitektur & Optimasi Performa `Telegram-Bot-Auto-Order`

**Tanggal:** 2026-11-27  
**Target Environment:** VPS 2 vCPU / 2 GB RAM  
**Skala Target:** `< 1.000` user terdaftar  
**Topologi Runtime:** Single-Process Embedded (`python bot.py` dengan `ENABLE_WEBHOOK=true` menjalankan Uvicorn `webhook:app` di event loop yang sama)

---

## 1. Tujuan

Mengoptimalkan `Telegram-Bot-Auto-Order` agar seluruh alur interaktif (menu `/start`, navigasi katalog, pembuatan QRIS invoice, konfirmasi pembayaran webhook & fulfillment) berjalan *non-blocking* dengan latensi minimal, sementara fitur broadcast massal berjalan pada throughput aman Telegram Bot API tanpa membuat bot utama *freeze* dan kebal terhadap `RetryAfter` (429) maupun restart.

---

## 2. Ringkasan Audit Bottleneck Saat Ini

1. **Pemrosesan Update Sequential (`bot.py`):** `create_application()` belum mengaktifkan `.concurrent_updates(True)` dan masih memakai `HTTPXRequest` default PTB. Selama loop `_handle_admin_broadcast_send()` berjalan, update user lain ikut antre.
2. **Database SQLite Sinkron & Per-Query Connect/Close (`database.py`):** Setiap operasi membuka dan menutup koneksi `sqlite3` sinkron di dalam handler `async`, mengulang overhead `PRAGMA` dan berisiko memblokir event loop saat write lock terjadi. Selain itu `orders(paykita_id)` belum terindeks.
3. **Operasi CPU-Bound Pillow/QRIS di Event Loop (`bot.py`):** `generate_qris_image()` dan `generate_invoice_image()` (1080×1080 RGBA, `GaussianBlur(14)`, `alpha_composite`, rotasi `BICUBIC`) berjalan sinkron di event loop. `_send_with_effect()` juga masih membaca file dari disk berulang jika `photo_path` dipakai.
4. **Media Cache Tidak Persisten & Bug Invalidasi `file_id` (`bot.py`):** `_menu_photo_cache` hanya di RAM (hilang saat restart) dan di `_send_menu_photo()` kegagalan `message_effect_id` ikut mereset `file_id` yang sebenarnya valid.
5. **Round-Trip `/start` & Polling Per-Order (`bot.py`):** `cmd_start()` mengirim `ChatAction.TYPING` sebelum menu, dan `_auto_check_payment()` membuat 1 `asyncio.Task` per order `PENDING` dengan interval mulai 2 detik meskipun webhook sudah aktif.
6. **Broadcast Tanpa Rate Limiter & Error Classification (`bot.py`):** `_handle_admin_broadcast_send()` memakai `asyncio.sleep(0.04)` statis, tidak menangani `RetryAfter`, dan mengirim ulang plain text bahkan untuk error `Forbidden` (user memblokir bot).

---

## 3. Arsitektur Target (Single-Process Async)

```
┌──────────────────────────────────────────────────────────────────────┐
│                   Single Python Asyncio Process                      │
│                                                                      │
│  PTB Application (concurrent_updates=True, HTTPXRequest pool=32)     │
│    ├── Command/Callback Handlers (Menu, Order, Admin)                │
│    ├── Centralized Payment Sweeper (1 task, interval 12s safety net) │
│    └── Embedded Uvicorn (webhook:app -> BackgroundTasks fulfillment) │
│                                                                      │
│  CPU Offload Pool (asyncio.to_thread)                                │
│    ├── generate_qris_image()                                         │
│    └── generate_invoice_image() + pre-rendered base template RAM     │
│                                                                      │
│  Priority Outbound Gate (outbound.py)                                │
│    ├── Lane P0 (HIGH): /start, menu, QRIS, fulfillment, channel      │
│    └── Lane P1 (LOW) : Broadcast Worker (Token Bucket AIMD ~22/s)    │
│                                                                      │
│  Broadcast Engine (broadcaster.py)                                   │
│    └── Checkpoint SQLite (broadcast_jobs) + Auto-Resume on startup   │
│                                                                      │
│  Data & Cache Layer (database.py)                                    │
│    ├── In-Memory Catalog Cache (invalidasi saat mutasi produk/stok)  │
│    ├── L1 RAM + SQLite media_cache (file_id menu.png persisten)      │
│    └── aiosqlite Persistent Connection + Write Lock + WAL Tuning     │
└──────────────────────────────────────────────────────────────────────┘
```

### Keputusan Desain Utama

1. **Single-Process + SQLite WAL + `aiosqlite` (bukan Redis/PostgreSQL):**
   - Di VPS 2 GB RAM dengan `< 1.000` user dan embedded webhook, satu proses async dengan `aiosqlite` + `asyncio.Lock` untuk write menghilangkan overhead IPC/RAM broker eksternal sekaligus mencegah `database is locked`.
   - PRAGMA tuning: `journal_mode=WAL`, `synchronous=NORMAL`, `temp_store=MEMORY`, `mmap_size=67108864`, `cache_size=-16000`, `busy_timeout=5000`.
   - Index baru: `idx_orders_paykita ON orders(paykita_id)` dan `idx_orders_pending ON orders(status, created_at)`.

2. **Media & Catalog Caching:**
   - Tabel baru `media_cache (key TEXT PRIMARY KEY, file_id TEXT NOT NULL, mtime REAL, updated_at TEXT)` menyimpan `file_id` `menu.png` agar instan sejak user pertama setelah restart.
   - `_send_menu_photo()` memisahkan retry tanpa `message_effect_id` dari fallback upload ulang bytes saat `file_id` benar-benar invalid.
   - Katalog produk aktif di-cache di RAM dan di-invalidate setiap kali admin mengubah produk/harga/stok atau saat `reserve_stock_for_order` / `claim_*` / `release_order_stock` mengubah stok.

3. **CPU Offload & Polling Consolidation:**
   - `generate_qris_image()` dan `generate_invoice_image()` dieksekusi lewat `asyncio.to_thread()`. Template dasar nota (meja, bayangan blur, kertas bergerigi, notch) di-render sekali di memori dan di-`.copy()` tiap transaksi.
   - Per-order `_auto_check_payment` diganti 1 *centralized sweeper* (setiap 12 detik mengecek order `PENDING` aktif & kedaluwarsa secara batch terukur) sebagai *safety net* webhook.

4. **Broadcast High-Throughput dengan Jalur Prioritas & Ketahanan Restart:**
   - **Outbound Priority Gate (`outbound.py`):** Semua pengiriman pesan Telegram dapat melewati gate prioritas. Lane `P0` (order/invoice/interaktif) selalu diproses sebelum Lane `P1` (broadcast).
   - **Adaptive Token Bucket (AIMD):** Baseline broadcast `22 msg/sec` dengan `Semaphore(6)` menyisakan headroom dari limit global ~30 msg/sec Telegram. Saat `RetryAfter(N)` muncul, worker melakukan global pause `N + 0.5` detik dan memangkas rate sementara (`rate = max(5.0, rate * 0.6)`), lalu menaikkan bertahap saat sukses.
   - **Auto-Cleanup User Inaktif:** Kolom `is_active INTEGER NOT NULL DEFAULT 1` pada tabel `users`. Error `Forbidden` / chat not found otomatis menandai `is_active = 0` dan di-skip pada broadcast berikutnya; `/start` mengaktifkan kembali `is_active = 1`. Fallback plain text hanya dijalankan untuk error parsing entity HTML (`Can't parse entities`).
   - **Persistent Checkpoint (`broadcast_jobs`):** Job broadcast disimpan di SQLite dengan `last_user_id`, `sent_count`, `failed_count`, `status` (`RUNNING`/`COMPLETED`/`CANCELLED`). Saat `post_init`, job `RUNNING` otomatis dilanjutkan dari `last_user_id` tanpa mengirim ulang ke user sebelumnya.

---

## 4. Rencana Tahapan Implementasi

1. **Tahap 1 (Quick Wins):** `concurrent_updates(True)` + `HTTPXRequest` pool, `asyncio.to_thread` untuk QRIS/Struk + pre-render template nota, perbaikan bug `file_id` vs `effect_id`, hapus `TYPING` di `/start`, dan penambahan index DB.
2. **Tahap 2 (Async DB, Cache & Sweeper):** Migrasi `database.py` ke `aiosqlite` (koneksi persisten + write lock + PRAGMA tuning), `media_cache` persisten, catalog cache in-memory, dan centralized payment sweeper.
3. **Tahap 3 (Priority Outbound & Broadcast Engine):** Implementasi `outbound.py` dan `broadcaster.py` (`broadcast_jobs`, `users.is_active`, AIMD `RetryAfter`, live progress edit admin, auto-resume).
4. **Tahap 4 (Verifikasi Terpadu):** Unit & integration test async (`unittest`/`pytest`), uji beban simulasi broadcast bersamaan dengan order webhook, serta verifikasi compile/startup.
