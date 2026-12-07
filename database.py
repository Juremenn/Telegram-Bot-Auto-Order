"""
database.py - Manajemen database SQLite

Tabel:
- users   : data pengguna Telegram
- products: katalog produk
- orders  : rekap order dan status pembayaran
"""

import asyncio
import sqlite3
import os
import json
import logging
from datetime import datetime, timezone
from contextlib import contextmanager
from typing import Any, Awaitable, Callable, Generator, Iterable, Sequence, TypeVar

import aiosqlite

import config

logger = logging.getLogger(__name__)

T = TypeVar("T")

_async_conn: aiosqlite.Connection | None = None
_async_conn_loop: asyncio.AbstractEventLoop | None = None
_write_lock: asyncio.Lock | None = None
_write_lock_loop: asyncio.AbstractEventLoop | None = None
_conn_init_lock: asyncio.Lock | None = None
_conn_init_lock_loop: asyncio.AbstractEventLoop | None = None
_catalog_cache: dict[int, dict[str, Any]] | None = None
_catalog_cache_version: int = 0
_catalog_cache_lock: asyncio.Lock | None = None
_catalog_cache_lock_loop: asyncio.AbstractEventLoop | None = None

_ASYNC_PRAGMAS = (
    "PRAGMA foreign_keys=ON",
    "PRAGMA journal_mode=WAL",
    "PRAGMA synchronous=NORMAL",
    "PRAGMA busy_timeout=5000",
    "PRAGMA temp_store=MEMORY",
    "PRAGMA mmap_size=67108864",
    "PRAGMA cache_size=-16000",
)


def _get_conn_init_lock() -> asyncio.Lock:
    """Ambil lock inisialisasi koneksi async untuk event loop yang sedang berjalan."""
    global _conn_init_lock, _conn_init_lock_loop
    loop = asyncio.get_running_loop()
    if _conn_init_lock is None or _conn_init_lock_loop is not loop:
        _conn_init_lock = asyncio.Lock()
        _conn_init_lock_loop = loop
    return _conn_init_lock


def _get_write_lock() -> asyncio.Lock:
    """Ambil write lock async untuk event loop yang sedang berjalan."""
    global _write_lock, _write_lock_loop
    loop = asyncio.get_running_loop()
    if _write_lock is None or _write_lock_loop is not loop:
        _write_lock = asyncio.Lock()
        _write_lock_loop = loop
    return _write_lock


def _get_catalog_cache_lock() -> asyncio.Lock:
    """Ambil lock cache katalog untuk event loop yang sedang berjalan."""
    global _catalog_cache_lock, _catalog_cache_lock_loop
    loop = asyncio.get_running_loop()
    if _catalog_cache_lock is None or _catalog_cache_lock_loop is not loop:
        _catalog_cache_lock = asyncio.Lock()
        _catalog_cache_lock_loop = loop
    return _catalog_cache_lock


def invalidate_catalog_cache() -> None:
    """Kosongkan cache katalog produk di RAM agar pembacaan berikutnya memuat ulang dari DB."""
    global _catalog_cache, _catalog_cache_version
    _catalog_cache = None
    _catalog_cache_version += 1


async def get_async_conn() -> aiosqlite.Connection:
    """Ambil atau buka koneksi aiosqlite persisten untuk event loop aktif."""
    global _async_conn, _async_conn_loop
    loop = asyncio.get_running_loop()
    if _async_conn is not None and _async_conn_loop is loop:
        return _async_conn

    async with _get_conn_init_lock():
        if _async_conn is not None and _async_conn_loop is loop:
            return _async_conn

        if _async_conn is not None:
            try:
                await _async_conn.close()
            except Exception:
                pass
            _async_conn = None
            _async_conn_loop = None

        db_dir = os.path.dirname(config.DB_PATH)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)

        conn = await aiosqlite.connect(config.DB_PATH, timeout=10.0)
        try:
            conn.row_factory = aiosqlite.Row
            for pragma in _ASYNC_PRAGMAS:
                async with conn.execute(pragma):
                    pass
            await conn.commit()
        except BaseException:
            try:
                await conn.close()
            except BaseException:
                pass
            raise

        _async_conn = conn
        _async_conn_loop = loop
        return conn


async def init_db_async() -> None:
    """Inisialisasi skema database lalu siapkan koneksi aiosqlite persisten."""
    await asyncio.to_thread(init_db)
    await get_async_conn()
    invalidate_catalog_cache()


async def close_db_async() -> None:
    """Tutup koneksi aiosqlite persisten dan reset lock per-loop."""
    global _async_conn, _async_conn_loop, _write_lock, _write_lock_loop, _conn_init_lock, _conn_init_lock_loop
    global _catalog_cache_lock, _catalog_cache_lock_loop
    if _async_conn is not None:
        try:
            await _async_conn.close()
        except Exception:
            pass
    _async_conn = None
    _async_conn_loop = None
    _write_lock = None
    _write_lock_loop = None
    _conn_init_lock = None
    _conn_init_lock_loop = None
    _catalog_cache_lock = None
    _catalog_cache_lock_loop = None
    invalidate_catalog_cache()


async def _fetch_one(sql: str, params: tuple[Any, ...] = ()) -> aiosqlite.Row | None:
    conn = await get_async_conn()
    async with conn.execute(sql, params) as cur:
        return await cur.fetchone()


async def _fetch_all(sql: str, params: tuple[Any, ...] = ()) -> list[aiosqlite.Row]:
    conn = await get_async_conn()
    async with conn.execute(sql, params) as cur:
        return list(await cur.fetchall())


async def _exec_write(
    conn: aiosqlite.Connection,
    sql: str,
    params: Sequence[Any] | tuple[Any, ...] = (),
) -> tuple[int, int]:
    """Jalankan DML tunggal dan tutup cursor secara deterministik; kembalikan (lastrowid, rowcount)."""
    async with conn.execute(sql, params) as cur:
        return (cur.lastrowid or 0), cur.rowcount


async def _exec_write_many(
    conn: aiosqlite.Connection,
    sql: str,
    seq_of_params: Iterable[Sequence[Any]],
) -> int:
    """Jalankan executemany dan tutup cursor secara deterministik; kembalikan rowcount."""
    async with conn.executemany(sql, seq_of_params) as cur:
        return cur.rowcount


async def _run_write(fn: Callable[[aiosqlite.Connection], Awaitable[T]]) -> T:
    """Jalankan operasi tulis DB di bawah _write_lock dengan commit/rollback eksplisit."""
    async with _get_write_lock():
        conn = await get_async_conn()
        try:
            result = await fn(conn)
            await conn.commit()
            return result
        except BaseException:
            try:
                await asyncio.shield(conn.rollback())
            except BaseException:
                pass
            raise


# ── Koneksi ───────────────────────────────────────────────────────────────────

def _get_connection() -> sqlite3.Connection:
    """Buat koneksi SQLite dengan row_factory."""
    db_dir = os.path.dirname(config.DB_PATH)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)
    conn = sqlite3.connect(config.DB_PATH, check_same_thread=False, timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


@contextmanager
def get_db() -> Generator[sqlite3.Connection, None, None]:
    """Context manager untuk koneksi database (auto-commit / rollback)."""
    conn = _get_connection()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ── Inisialisasi Tabel ────────────────────────────────────────────────────────

def init_db() -> None:
    """Buat semua tabel jika belum ada dan isi produk contoh."""
    with get_db() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS users (
                id              INTEGER PRIMARY KEY,
                telegram_id     INTEGER UNIQUE NOT NULL,
                username        TEXT,
                full_name       TEXT,
                is_active       INTEGER NOT NULL DEFAULT 1,
                blocked_at      TEXT,
                created_at      TEXT NOT NULL DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS products (
                id               INTEGER PRIMARY KEY AUTOINCREMENT,
                name             TEXT NOT NULL,
                description      TEXT,
                price            INTEGER NOT NULL,   -- harga dalam rupiah (integer)
                stock            INTEGER DEFAULT -1, -- -1 = unlimited
                delivery_content TEXT DEFAULT '',    -- pesan / info akun yang otomatis dikirim setelah bayar
                is_active        INTEGER DEFAULT 1,
                created_at       TEXT NOT NULL DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS orders (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                order_ref       TEXT UNIQUE NOT NULL,   -- referensi unik (misal: ORD-20260825-XXXX)
                paykita_id      TEXT,                   -- ID order dari PayKita
                user_id         INTEGER NOT NULL,
                product_id      INTEGER NOT NULL,
                qty             INTEGER NOT NULL DEFAULT 1,
                base_amount     INTEGER NOT NULL,       -- harga sebelum fee unik
                final_amount    INTEGER,                -- nominal akhir dari PayKita
                status          TEXT NOT NULL DEFAULT 'PENDING',
                -- PENDING | PAID | PROCESSING | COMPLETED | FAILED | EXPIRED
                qris_data       TEXT,   -- konten QRIS string
                checkout_url    TEXT,   -- URL halaman pembayaran PayKita
                payment_info    TEXT,   -- JSON respons PayKita (disimpan sebagai teks)
                fulfillment     TEXT,   -- hasil fulfillment (lisensi, akun, dsb.)
                chat_id         INTEGER, -- Telegram chat_id
                message_id      INTEGER, -- Telegram message_id untuk pin & auto update
                channel_invoice_msg_id INTEGER, -- Telegram message_id invoice di channel
                created_at      TEXT NOT NULL DEFAULT (datetime('now')),
                paid_at         TEXT,
                completed_at    TEXT,
                FOREIGN KEY (user_id)    REFERENCES users(id),
                FOREIGN KEY (product_id) REFERENCES products(id)
            );

            CREATE TABLE IF NOT EXISTS product_stocks (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                product_id  INTEGER NOT NULL,
                content     TEXT NOT NULL,        -- info akun/lisensi per unit stok
                is_used     INTEGER DEFAULT 0,    -- 0 = ready, 1 = sold
                order_id    INTEGER,              -- ID order pembeli
                created_at  TEXT NOT NULL DEFAULT (datetime('now')),
                used_at     TEXT,
                FOREIGN KEY (product_id) REFERENCES products(id),
                FOREIGN KEY (order_id)   REFERENCES orders(id)
            );

            CREATE TABLE IF NOT EXISTS admin_states (
                telegram_id INTEGER PRIMARY KEY,
                state       TEXT NOT NULL,
                data        TEXT,
                updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
            );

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
                status       TEXT NOT NULL DEFAULT 'RUNNING',
                last_user_id INTEGER NOT NULL DEFAULT 0,
                total_users  INTEGER NOT NULL DEFAULT 0,
                sent_count   INTEGER NOT NULL DEFAULT 0,
                fail_count   INTEGER NOT NULL DEFAULT 0,
                created_at   TEXT NOT NULL DEFAULT (datetime('now')),
                finished_at  TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_orders_user   ON orders(user_id);
            CREATE INDEX IF NOT EXISTS idx_orders_ref    ON orders(order_ref);
            CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
            CREATE INDEX IF NOT EXISTS idx_orders_paykita ON orders(paykita_id);
            CREATE INDEX IF NOT EXISTS idx_orders_pending_status ON orders(status, created_at);
            CREATE INDEX IF NOT EXISTS idx_stocks_prod   ON product_stocks(product_id, is_used);
        """)

        # Migrasi: pastikan kolom is_active dan blocked_at ada di users
        cols_users = [r["name"] for r in conn.execute("PRAGMA table_info(users)").fetchall()]
        if "is_active" not in cols_users:
            conn.execute("ALTER TABLE users ADD COLUMN is_active INTEGER NOT NULL DEFAULT 1")
        if "blocked_at" not in cols_users:
            conn.execute("ALTER TABLE users ADD COLUMN blocked_at TEXT")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_users_active ON users(is_active, id)")

        # Migrasi: pastikan kolom delivery_content ada jika tabel sudah pernah dibuat sebelumnya
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(products)").fetchall()]
        if "delivery_content" not in cols:
            conn.execute("ALTER TABLE products ADD COLUMN delivery_content TEXT DEFAULT ''")

        # Migrasi: pastikan kolom chat_id, message_id, dan channel_invoice_msg_id ada di orders
        cols_orders = [r["name"] for r in conn.execute("PRAGMA table_info(orders)").fetchall()]
        if "chat_id" not in cols_orders:
            conn.execute("ALTER TABLE orders ADD COLUMN chat_id INTEGER")
        if "message_id" not in cols_orders:
            conn.execute("ALTER TABLE orders ADD COLUMN message_id INTEGER")
        if "channel_invoice_msg_id" not in cols_orders:
            conn.execute("ALTER TABLE orders ADD COLUMN channel_invoice_msg_id INTEGER")

        # Bersihkan item stok yang sudah pernah terjual dari pool
        conn.execute("DELETE FROM product_stocks WHERE is_used = 1")

        # Isi produk contoh jika tabel masih kosong
        row = conn.execute("SELECT COUNT(*) AS cnt FROM products").fetchone()
        if row["cnt"] == 0:
            _seed_products(conn)

    sync_all_products_stock()
    invalidate_catalog_cache()
    logger.info("Database diinisialisasi: %s", config.DB_PATH)


def _seed_products(conn: sqlite3.Connection) -> None:
    """Isi produk demo."""
    products = [
        (
            "Akun Netflix Premium 1 Bulan",
            "Akun Netflix Premium, 4 layar UHD, garansi 30 hari.",
            45_000,
            -1,
            "📧 Email: netflix.user@mail.com\n🔑 Password: NetFlixPass2026\n📌 Profile: No. 1 (PIN: 1234)\n⚠️ Dilarang ubah password/email.",
        ),
        (
            "Akun Spotify Premium 1 Bulan",
            "Akun Spotify Premium individual, streaming tanpa iklan.",
            25_000,
            -1,
            "📧 Email: spotify.premium@mail.com\n🔑 Password: SpotifyPass2026\n🎵 Selamat mendengarkan musik tanpa jeda!",
        ),
        (
            "VPN Premium 30 Hari",
            "Akses VPN cepat, server 50+ negara, bandwidth unlimited.",
            35_000,
            50,
            "🔑 License Key: VPN-PREM-9948-2847-XF88\n🌐 Download app: https://example.com/vpn\n📋 Paste license key di aplikasi.",
        ),
        (
            "Domain .com 1 Tahun",
            "Registrasi domain .com baru untuk 1 tahun.",
            150_000,
            -1,
            "🌐 Kode Kupon Registrasi: DOMAIN-COM-2026-X88\n🔗 Link redeem: https://example.com/domain/redeem",
        ),
    ]
    conn.executemany(
        """
        INSERT INTO products (name, description, price, stock, delivery_content)
        VALUES (?, ?, ?, ?, ?)
        """,
        products,
    )
    logger.info("Produk demo berhasil ditambahkan.")


# ── Helper: Users ─────────────────────────────────────────────────────────────

def upsert_user(telegram_id: int, username: str | None, full_name: str) -> None:
    """Simpan atau perbarui data pengguna."""
    with get_db() as conn:
        conn.execute(
            """
            INSERT INTO users (telegram_id, username, full_name, is_active, blocked_at)
            VALUES (?, ?, ?, 1, NULL)
            ON CONFLICT(telegram_id) DO UPDATE SET
                username   = excluded.username,
                full_name  = excluded.full_name,
                is_active  = 1,
                blocked_at = NULL
            """,
            (telegram_id, username, full_name),
        )


def get_user_db_id(telegram_id: int) -> int | None:
    """Ambil primary key (id) pengguna berdasarkan telegram_id."""
    with get_db() as conn:
        row = conn.execute(
            "SELECT id FROM users WHERE telegram_id = ?", (telegram_id,)
        ).fetchone()
    return row["id"] if row else None


def get_all_users() -> list[sqlite3.Row]:
    """Ambil semua pengguna yang terdaftar di database untuk keperluan broadcast."""
    with get_db() as conn:
        return conn.execute(
            "SELECT telegram_id, username, full_name, created_at FROM users ORDER BY id ASC"
        ).fetchall()


def get_user_count() -> int:
    """Hitung total pengguna yang terdaftar."""
    with get_db() as conn:
        row = conn.execute("SELECT COUNT(*) AS cnt FROM users").fetchone()
        return row["cnt"] if row else 0


# ── Helper: Products ──────────────────────────────────────────────────────────

def get_all_products(only_in_stock: bool = False) -> list[sqlite3.Row]:
    with get_db() as conn:
        if only_in_stock:
            return conn.execute(
                "SELECT * FROM products WHERE is_active = 1 AND (stock > 0 OR stock = -1) ORDER BY id"
            ).fetchall()
        return conn.execute(
            "SELECT * FROM products WHERE is_active = 1 ORDER BY id"
        ).fetchall()


def get_product(product_id: int, include_inactive: bool = False) -> sqlite3.Row | None:
    with get_db() as conn:
        if include_inactive:
            return conn.execute(
                "SELECT * FROM products WHERE id = ?", (product_id,)
            ).fetchone()
        return conn.execute(
            "SELECT * FROM products WHERE id = ? AND is_active = 1", (product_id,)
        ).fetchone()


def add_product(
    name: str,
    description: str,
    price: int,
    stock: int = -1,
    delivery_content: str = "",
) -> int:
    """Tambah produk baru ke katalog."""
    with get_db() as conn:
        cursor = conn.execute(
            """
            INSERT INTO products (name, description, price, stock, delivery_content, is_active)
            VALUES (?, ?, ?, ?, ?, 1)
            """,
            (name, description, price, stock, delivery_content),
        )
        product_id = cursor.lastrowid  # type: ignore[assignment]
    invalidate_catalog_cache()
    return product_id  # type: ignore[return-value]


def update_product_delivery_content(product_id: int, delivery_content: str) -> None:
    """Ubah pesan pengiriman / info akun yang dikirim setelah bayar."""
    with get_db() as conn:
        conn.execute(
            "UPDATE products SET delivery_content = ? WHERE id = ?",
            (delivery_content, product_id),
        )
    invalidate_catalog_cache()


def update_product_name(product_id: int, name: str) -> None:
    """Ubah nama produk."""
    with get_db() as conn:
        conn.execute("UPDATE products SET name = ? WHERE id = ?", (name, product_id))
    invalidate_catalog_cache()


def update_product_description(product_id: int, description: str) -> None:
    """Ubah deskripsi produk."""
    with get_db() as conn:
        conn.execute("UPDATE products SET description = ? WHERE id = ?", (description, product_id))
    invalidate_catalog_cache()


def update_product_price(product_id: int, price: int) -> None:
    """Ubah harga produk."""
    with get_db() as conn:
        conn.execute("UPDATE products SET price = ? WHERE id = ?", (price, product_id))
    invalidate_catalog_cache()


def update_product_stock(product_id: int, new_stock: int) -> None:
    """Ubah jumlah stok produk (misal: 0, 50, atau -1 untuk unlimited)."""
    with get_db() as conn:
        conn.execute(
            "UPDATE products SET stock = ? WHERE id = ?",
            (new_stock, product_id),
        )
    invalidate_catalog_cache()


def adjust_product_stock(product_id: int, delta: int) -> int | None:
    """
    Tambah atau kurangi stok produk.
    Mengembalikan nilai stok yang baru.
    """
    new_stock: int | None = None
    with get_db() as conn:
        prod = conn.execute("SELECT stock FROM products WHERE id = ?", (product_id,)).fetchone()
        if not prod:
            return None
        current = prod["stock"]
        if current == -1:
            # Jika sebelumnya unlimited dan ditambah, set ke delta atau tetap
            new_stock = max(0, delta) if delta > 0 else 0
        else:
            new_stock = max(0, current + delta)

        conn.execute("UPDATE products SET stock = ? WHERE id = ?", (new_stock, product_id))
    invalidate_catalog_cache()
    return new_stock


def delete_product(product_id: int) -> None:
    """Nonaktifkan / hapus produk dari katalog."""
    with get_db() as conn:
        # Cek apakah sudah pernah dipesan
        orders_cnt = conn.execute(
            "SELECT COUNT(*) AS cnt FROM orders WHERE product_id = ?", (product_id,)
        ).fetchone()["cnt"]

        if orders_cnt > 0:
            # Soft delete agar riwayat order masa lalu tetap terjaga
            conn.execute("UPDATE products SET is_active = 0 WHERE id = ?", (product_id,))
        else:
            # Hard delete jika belum pernah ada transaksi
            conn.execute("DELETE FROM product_stocks WHERE product_id = ?", (product_id,))
            conn.execute("DELETE FROM products WHERE id = ?", (product_id,))
    invalidate_catalog_cache()


# ── Helper: Stock Items (Info Akun Per Unit Stok) ────────────────────────────

def add_stock_items(product_id: int, items: list[str]) -> int:
    """Tambah satu atau beberapa item stok akun ke pool produk."""
    clean_items = [it.strip() for it in items if it.strip()]
    if not clean_items:
        return 0
    with get_db() as conn:
        conn.executemany(
            "INSERT INTO product_stocks (product_id, content, is_used) VALUES (?, ?, 0)",
            [(product_id, it) for it in clean_items],
        )
    sync_product_stock_count(product_id)
    return len(clean_items)


def get_available_stock_items(product_id: int) -> list[sqlite3.Row]:
    """Ambil semua stok yang masih tersedia (ready / belum terjual)."""
    with get_db() as conn:
        return conn.execute(
            "SELECT * FROM product_stocks WHERE product_id = ? AND is_used = 0 ORDER BY id ASC",
            (product_id,),
        ).fetchall()


def get_all_stock_items(product_id: int) -> list[sqlite3.Row]:
    """Ambil semua stok (tersedia & terjual)."""
    with get_db() as conn:
        return conn.execute(
            "SELECT * FROM product_stocks WHERE product_id = ? ORDER BY is_used ASC, id ASC",
            (product_id,),
        ).fetchall()


def get_stock_item(stock_id: int) -> sqlite3.Row | None:
    """Ambil data satu item stok berdasarkan ID."""
    with get_db() as conn:
        return conn.execute(
            "SELECT * FROM product_stocks WHERE id = ?", (stock_id,)
        ).fetchone()


def update_stock_item_content(stock_id: int, content: str) -> None:
    """Edit isi pesan info akun pada stok tertentu."""
    with get_db() as conn:
        conn.execute("UPDATE product_stocks SET content = ? WHERE id = ?", (content, stock_id))


def delete_stock_item(stock_id: int) -> None:
    """Hapus satu item stok."""
    # BUG-07: Pastikan product_id di-init sebelum with-block agar tidak UnboundLocalError
    product_id: int | None = None
    with get_db() as conn:
        row = conn.execute("SELECT product_id FROM product_stocks WHERE id = ?", (stock_id,)).fetchone()
        if row:
            product_id = row["product_id"]
            conn.execute("DELETE FROM product_stocks WHERE id = ?", (stock_id,))
    if product_id is not None:
        sync_product_stock_count(product_id)


def claim_stock_item(product_id: int, order_id: int | None = None) -> str | None:
    """
    Ambil 1 item stok akun yang ready (FIFO), langsung singkirkan/hapus dari pool
    stok aktif, dan kembalikan isi info akunnya untuk disimpan di riwayat order.
    """
    with get_db() as conn:
        item = conn.execute(
            "SELECT id, content FROM product_stocks WHERE product_id = ? AND is_used = 0 ORDER BY id ASC LIMIT 1",
            (product_id,),
        ).fetchone()
        if item:
            conn.execute("DELETE FROM product_stocks WHERE id = ?", (item["id"],))
            content = item["content"]
        else:
            content = None
    sync_product_stock_count(product_id)
    return content


def reserve_stock_for_order(product_id: int, order_id: int, qty: int = 1) -> bool:
    """
    Kunci/reservasi sejumlah `qty` unit stok untuk order yang baru dibuat (tahap pending/QRIS).
    Stok yang di-reserve (is_used = 2) langsung tidak dihitung lagi di katalog,
    sehingga pembeli lain tidak akan bisa membeli unit yang sama saat proses transfer.
    """
    if qty <= 0:
        return False

    reserved = False
    with get_db() as conn:
        prod = conn.execute("SELECT stock FROM products WHERE id = ?", (product_id,)).fetchone()
        if not prod:
            return False

        # Jika produk unlimited, tidak perlu kunci stok pool
        if prod["stock"] == -1:
            return True

        # Cek apakah produk memiliki item di pool stock
        pool_items = conn.execute(
            "SELECT id FROM product_stocks WHERE product_id = ? AND is_used = 0 ORDER BY id ASC LIMIT ?",
            (product_id, qty),
        ).fetchall()

        if pool_items:
            if len(pool_items) < qty:
                return False  # Stok ready tidak cukup

            item_ids = [it["id"] for it in pool_items]
            placeholders = ",".join("?" for _ in item_ids)
            conn.execute(
                f"UPDATE product_stocks SET is_used = 2, order_id = ? WHERE id IN ({placeholders})",
                [order_id] + item_ids,
            )
            # Hitung sisa stok yang benar-benar ready (is_used = 0)
            avail = conn.execute(
                "SELECT COUNT(*) AS avail FROM product_stocks WHERE product_id = ? AND is_used = 0",
                (product_id,),
            ).fetchone()["avail"]
            conn.execute("UPDATE products SET stock = ? WHERE id = ?", (avail, product_id))
            reserved = True
        elif prod["stock"] >= qty:
            # Jika produk tanpa pool akun tapi punya manual stock counter
            conn.execute("UPDATE products SET stock = stock - ? WHERE id = ? AND stock >= ?", (qty, product_id, qty))
            reserved = True
    if reserved:
        invalidate_catalog_cache()
    return reserved


def claim_reserved_stock_items(product_id: int, order_id: int, qty: int = 1) -> list[str]:
    """
    Klaim semua stok yang sudah di-reservasi untuk order ini saat pembayaran sukses (PAID).
    Hapus unit dari pool dan kembalikan daftar string isi info akunnya.
    """
    contents: list[str] = []
    with get_db() as conn:
        items = conn.execute(
            "SELECT id, content FROM product_stocks WHERE order_id = ? AND is_used = 2 ORDER BY id ASC",
            (order_id,),
        ).fetchall()
        if items:
            item_ids = [it["id"] for it in items]
            placeholders = ",".join("?" for _ in item_ids)
            conn.execute(f"DELETE FROM product_stocks WHERE id IN ({placeholders})", item_ids)
            contents = [it["content"] for it in items]
        else:
            # Fallback jika order belum sempat di-reserve atau produk lama
            fallback_items = conn.execute(
                "SELECT id, content FROM product_stocks WHERE product_id = ? AND is_used = 0 ORDER BY id ASC LIMIT ?",
                (product_id, qty),
            ).fetchall()
            if fallback_items:
                f_ids = [it["id"] for it in fallback_items]
                placeholders = ",".join("?" for _ in f_ids)
                conn.execute(f"DELETE FROM product_stocks WHERE id IN ({placeholders})", f_ids)
                contents = [it["content"] for it in fallback_items]

    sync_product_stock_count(product_id)
    return contents


def claim_reserved_stock_item(product_id: int, order_id: int) -> str | None:
    """Wrapper single-item untuk kompatibilitas."""
    items = claim_reserved_stock_items(product_id, order_id, qty=1)
    return items[0] if items else None


def release_order_stock(order_ref: str) -> None:
    """
    Lepaskan / kembalikan stok yang di-reservasi jika order dibatalkan (CANCELLED),
    gagal (FAILED), atau kadaluarsa (EXPIRED).
    Stok akan langsung kembali bertambah dan ready untuk dibeli pembeli lain.
    """
    with get_db() as conn:
        order = conn.execute("SELECT id, product_id, qty, status FROM orders WHERE order_ref = ?", (order_ref,)).fetchone()
        if not order:
            return
        if order["status"] in ("PAID", "COMPLETED"):
            return

        order_id = order["id"]
        pid = order["product_id"]
        qty = order["qty"] if ("qty" in order.keys() and order["qty"]) else 1

        # 1. Kembalikan item pool yang statusnya reserved (is_used = 2) menjadi ready (is_used = 0)
        cursor = conn.execute(
            "UPDATE product_stocks SET is_used = 0, order_id = NULL WHERE order_id = ? AND is_used = 2",
            (order_id,),
        )
        released_pool_count = cursor.rowcount

        # 2. Jika tidak ada di pool dan produk bukan unlimited (-1), kembalikan manual stock counter
        prod = conn.execute("SELECT stock FROM products WHERE id = ?", (pid,)).fetchone()
        if prod and prod["stock"] != -1 and released_pool_count == 0:
            conn.execute("UPDATE products SET stock = stock + ? WHERE id = ?", (qty, pid))

    sync_product_stock_count(pid)


def sync_product_stock_count(product_id: int) -> int:
    """
    Sinkronisasi kolom stock di tabel products sesuai jumlah item di product_stocks.
    Jika produk bertipe pool atau stock >= 0:
    update stock = COUNT(is_used = 0).
    Jika tidak ada item ready, stock = 0.
    """
    result = 0
    with get_db() as conn:
        prod = conn.execute("SELECT stock FROM products WHERE id = ?", (product_id,)).fetchone()
        if not prod:
            return 0

        avail = conn.execute(
            "SELECT COUNT(*) AS avail FROM product_stocks WHERE product_id = ? AND is_used = 0",
            (product_id,),
        ).fetchone()["avail"]

        # Jika produk bukan unlimited (-1), atau jika ada item pool:
        if prod["stock"] != -1 or avail > 0:
            conn.execute("UPDATE products SET stock = ? WHERE id = ?", (avail, product_id))
            result = avail
        else:
            result = -1
    invalidate_catalog_cache()
    return result


def sync_all_products_stock() -> None:
    """Sinkronisasi stok semua produk aktif dalam SATU transaksi dengan agregasi query tunggal."""
    with get_db() as conn:
        prods = conn.execute("SELECT id, stock FROM products WHERE is_active = 1").fetchall()
        stock_rows = conn.execute(
            """
            SELECT product_id,
                   SUM(CASE WHEN is_used = 0 THEN 1 ELSE 0 END) AS avail,
                   COUNT(*) AS total
            FROM product_stocks
            GROUP BY product_id
            """
        ).fetchall()
        stock_map = {r["product_id"]: (r["avail"] or 0, r["total"] or 0) for r in stock_rows}
        updates: list[tuple[int, int]] = []
        for p in prods:
            pid = p["id"]
            avail, total = stock_map.get(pid, (0, 0))
            if (p["stock"] != -1 or avail > 0 or total > 0) and p["stock"] != avail:
                updates.append((avail, pid))
        if updates:
            conn.executemany("UPDATE products SET stock = ? WHERE id = ?", updates)
    invalidate_catalog_cache()


# ── Helper: Orders ────────────────────────────────────────────────────────────

def create_order(
    order_ref: str,
    user_id: int,
    product_id: int,
    qty: int,
    base_amount: int,
) -> int:
    """Buat order baru dan kembalikan ID-nya."""
    with get_db() as conn:
        cursor = conn.execute(
            """
            INSERT INTO orders (order_ref, user_id, product_id, qty, base_amount)
            VALUES (?, ?, ?, ?, ?)
            """,
            (order_ref, user_id, product_id, qty, base_amount),
        )
        return cursor.lastrowid  # type: ignore[return-value]


def update_order_paykita(
    order_ref: str,
    paykita_id: str,
    final_amount: int | None,
    qris_data: str | None,
    checkout_url: str | None,
    payment_info: str,
) -> None:
    """Simpan data PayKita ke order setelah berhasil dibuat."""
    with get_db() as conn:
        conn.execute(
            """
            UPDATE orders
            SET paykita_id   = ?,
                final_amount = ?,
                qris_data    = ?,
                checkout_url = ?,
                payment_info = ?
            WHERE order_ref = ?
            """,
            (paykita_id, final_amount, qris_data, checkout_url, payment_info, order_ref),
        )


def update_order_status(order_ref: str, status: str) -> None:
    """Perbarui status order."""
    now = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        if status == "PAID":
            conn.execute(
                "UPDATE orders SET status = ?, paid_at = ? WHERE order_ref = ?",
                (status, now, order_ref),
            )
        elif status == "COMPLETED":
            conn.execute(
                "UPDATE orders SET status = ?, completed_at = ? WHERE order_ref = ?",
                (status, now, order_ref),
            )
        else:
            conn.execute(
                "UPDATE orders SET status = ? WHERE order_ref = ?",
                (status, order_ref),
            )


def mark_order_processing_if_pending(order_ref: str) -> bool:
    """
    BUG-01 / BUG-11 / BUG-12 — Atomic idempotency guard.
    Update status ke PROCESSING hanya jika status saat ini masih PENDING.
    Return True  = berhasil diklaim → lanjutkan fulfillment.
    Return False = order sudah diproses proses lain → skip.
    """
    now = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        cursor = conn.execute(
            "UPDATE orders SET status = 'PROCESSING', paid_at = ? "
            "WHERE order_ref = ? AND status = 'PENDING'",
            (now, order_ref),
        )
        return cursor.rowcount > 0


def get_user_pending_order_count(user_db_id: int) -> int:
    """BUG-18: Hitung jumlah order PENDING milik user (untuk rate limiting)."""
    with get_db() as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM orders WHERE user_id = ? AND status = 'PENDING'",
            (user_db_id,),
        ).fetchone()
        return row["cnt"] if row else 0


def update_order_fulfillment(order_ref: str, fulfillment: str) -> None:
    """Simpan hasil fulfillment ke order dan tandai COMPLETED."""
    now = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        conn.execute(
            "UPDATE orders SET fulfillment = ?, status = 'COMPLETED', completed_at = ? WHERE order_ref = ?",
            (fulfillment, now, order_ref),
        )


def get_order_by_ref(order_ref: str) -> sqlite3.Row | None:
    with get_db() as conn:
        return conn.execute(
            "SELECT * FROM orders WHERE order_ref = ?", (order_ref,)
        ).fetchone()


def get_order_by_paykita_id(paykita_id: str) -> sqlite3.Row | None:
    with get_db() as conn:
        return conn.execute(
            "SELECT * FROM orders WHERE paykita_id = ?", (paykita_id,)
        ).fetchone()


def update_order_telegram_msg(order_ref: str, chat_id: int, message_id: int) -> None:
    """Simpan chat_id dan message_id pesan order Telegram untuk auto update & pin."""
    with get_db() as conn:
        conn.execute(
            "UPDATE orders SET chat_id = ?, message_id = ? WHERE order_ref = ?",
            (chat_id, message_id, order_ref),
        )


def get_pending_orders_with_msg() -> list[sqlite3.Row]:
    """Ambil order yang masih PENDING dan memiliki paykita_id untuk auto-check."""
    with get_db() as conn:
        return conn.execute(
            """
            SELECT * FROM orders
            WHERE status = 'PENDING'
              AND paykita_id IS NOT NULL
              AND chat_id IS NOT NULL
              AND message_id IS NOT NULL
            ORDER BY created_at DESC
            """
        ).fetchall()


def get_user_orders(user_db_id: int, limit: int = 10) -> list[sqlite3.Row]:
    """Ambil daftar order terbaru milik pengguna."""
    with get_db() as conn:
        return conn.execute(
            """
            SELECT o.*, p.name AS product_name
            FROM orders o
            JOIN products p ON o.product_id = p.id
            WHERE o.user_id = ?
            ORDER BY o.created_at DESC
            LIMIT ?
            """,
            (user_db_id, limit),
        ).fetchall()


# ── Helper: Persistent Admin State ───────────────────────────────────────────

def set_admin_state(telegram_id: int, state: str, data: dict | None = None) -> None:
    """Simpan state admin ke database agar tidak hilang saat bot restart."""
    now = datetime.now(timezone.utc).isoformat()
    data_json = json.dumps(data) if data else "{}"
    with get_db() as conn:
        conn.execute(
            """
            INSERT INTO admin_states (telegram_id, state, data, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(telegram_id) DO UPDATE SET state = excluded.state, data = excluded.data, updated_at = excluded.updated_at
            """,
            (telegram_id, state, data_json, now),
        )


def get_admin_state(telegram_id: int) -> tuple[str, dict]:
    """Ambil state admin yang aktif dari database."""
    with get_db() as conn:
        row = conn.execute(
            "SELECT state, data FROM admin_states WHERE telegram_id = ?", (telegram_id,)
        ).fetchone()
        if row:
            try:
                data = json.loads(row["data"]) if row["data"] else {}
            except Exception:
                data = {}
            return row["state"], data
    return "", {}


def clear_admin_state(telegram_id: int) -> None:
    """Hapus state admin dari database."""
    with get_db() as conn:
        conn.execute("DELETE FROM admin_states WHERE telegram_id = ?", (telegram_id,))


# ── Async Helper: Users ───────────────────────────────────────────────────────

async def upsert_user_async(telegram_id: int, username: str | None, full_name: str) -> None:
    """Simpan atau perbarui data pengguna secara async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn,
            """
            INSERT INTO users (telegram_id, username, full_name, is_active, blocked_at)
            VALUES (?, ?, ?, 1, NULL)
            ON CONFLICT(telegram_id) DO UPDATE SET
                username   = excluded.username,
                full_name  = excluded.full_name,
                is_active  = 1,
                blocked_at = NULL
            """,
            (telegram_id, username, full_name),
        )

    await _run_write(_op)


async def get_user_db_id_async(telegram_id: int) -> int | None:
    """Ambil primary key (id) pengguna berdasarkan telegram_id secara async."""
    row = await _fetch_one("SELECT id FROM users WHERE telegram_id = ?", (telegram_id,))
    return row["id"] if row else None


async def get_user_telegram_id_async(user_db_id: int) -> int | None:
    """Ambil telegram_id pengguna berdasarkan primary key id secara async."""
    row = await _fetch_one("SELECT telegram_id FROM users WHERE id = ?", (user_db_id,))
    return row["telegram_id"] if row else None


async def get_user_summary_async(user_db_id: int) -> aiosqlite.Row | None:
    """Ambil ringkasan nama dan username pengguna berdasarkan id secara async."""
    return await _fetch_one("SELECT full_name, username FROM users WHERE id = ?", (user_db_id,))


async def get_all_users_async() -> list[aiosqlite.Row]:
    """Ambil semua pengguna terdaftar secara async."""
    return await _fetch_all(
        "SELECT telegram_id, username, full_name, created_at FROM users ORDER BY id ASC"
    )


async def get_user_count_async() -> int:
    """Hitung total pengguna terdaftar secara async."""
    row = await _fetch_one("SELECT COUNT(*) AS cnt FROM users")
    return row["cnt"] if row else 0


async def mark_users_inactive_async(telegram_ids: Sequence[int]) -> int:
    """Tandai sekumpulan pengguna sebagai tidak aktif (mis. blokir bot) secara async."""
    unique_ids = list(dict.fromkeys(int(uid) for uid in telegram_ids))
    if not unique_ids:
        return 0
    now = datetime.now(timezone.utc).isoformat()

    async def _op(conn: aiosqlite.Connection) -> int:
        updated = 0
        chunk_size = 500
        for i in range(0, len(unique_ids), chunk_size):
            chunk = unique_ids[i : i + chunk_size]
            placeholders = ",".join("?" for _ in chunk)
            _, rowcount = await _exec_write(
                conn,
                f"UPDATE users SET is_active = 0, blocked_at = ? WHERE telegram_id IN ({placeholders})",
                [now, *chunk],
            )
            updated += max(0, rowcount)
        return updated

    return await _run_write(_op)


async def get_all_active_users_async(after_user_id: int = 0) -> list[aiosqlite.Row]:
    """Ambil pengguna aktif (is_active = 1) dengan id > after_user_id secara async."""
    return await _fetch_all(
        "SELECT id, telegram_id, username, full_name, is_active, created_at "
        "FROM users WHERE is_active = 1 AND id > ? ORDER BY id ASC",
        (after_user_id,),
    )


async def get_active_user_count_async() -> int:
    """Hitung total pengguna aktif (is_active = 1) secara async."""
    row = await _fetch_one("SELECT COUNT(*) AS cnt FROM users WHERE is_active = 1")
    return row["cnt"] if row else 0


# ── Async Helper: Products ────────────────────────────────────────────────────

async def _ensure_catalog_cache() -> dict[int, dict[str, Any]]:
    """Pastikan cache katalog produk di RAM terisi dari SQLite secara thread-safe."""
    global _catalog_cache
    if _catalog_cache is not None:
        return _catalog_cache

    async with _get_catalog_cache_lock():
        while _catalog_cache is None:
            ver = _catalog_cache_version
            rows = await _fetch_all("SELECT * FROM products ORDER BY id ASC")
            loaded = {int(row["id"]): dict(row) for row in rows}
            if _catalog_cache_version == ver:
                _catalog_cache = loaded
                break
        return _catalog_cache  # type: ignore[return-value]


async def get_all_products_async(only_in_stock: bool = False) -> list[dict[str, Any]]:
    """Ambil daftar produk aktif secara async dari cache RAM."""
    cache = await _ensure_catalog_cache()
    if only_in_stock:
        return [
            dict(prod)
            for prod in cache.values()
            if prod["is_active"] == 1 and (prod["stock"] > 0 or prod["stock"] == -1)
        ]
    return [dict(prod) for prod in cache.values() if prod["is_active"] == 1]


async def get_product_async(product_id: int, include_inactive: bool = False) -> dict[str, Any] | None:
    """Ambil detail satu produk secara async dari cache RAM."""
    cache = await _ensure_catalog_cache()
    prod = cache.get(product_id)
    if prod is None:
        return None
    if not include_inactive and prod["is_active"] != 1:
        return None
    return dict(prod)


async def add_product_async(
    name: str,
    description: str,
    price: int,
    stock: int = -1,
    delivery_content: str = "",
) -> int:
    """Tambah produk baru ke katalog secara async."""
    async def _op(conn: aiosqlite.Connection) -> int:
        lastrowid, _ = await _exec_write(
            conn,
            """
            INSERT INTO products (name, description, price, stock, delivery_content, is_active)
            VALUES (?, ?, ?, ?, ?, 1)
            """,
            (name, description, price, stock, delivery_content),
        )
        return lastrowid

    product_id = await _run_write(_op)
    invalidate_catalog_cache()
    return product_id


_PRODUCT_UPDATABLE_COLUMNS = frozenset(
    {"delivery_content", "name", "description", "price", "stock"}
)


async def _update_product_column_async(product_id: int, column: str, value: Any) -> None:
    """Helper internal untuk memperbarui satu kolom produk secara async."""
    if column not in _PRODUCT_UPDATABLE_COLUMNS:
        raise ValueError(f"Unsupported product column: {column}")

    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn, f"UPDATE products SET {column} = ? WHERE id = ?", (value, product_id)
        )

    await _run_write(_op)
    invalidate_catalog_cache()


async def update_product_delivery_content_async(product_id: int, delivery_content: str) -> None:
    """Ubah pesan pengiriman / info akun produk secara async."""
    await _update_product_column_async(product_id, "delivery_content", delivery_content)


async def update_product_name_async(product_id: int, name: str) -> None:
    """Ubah nama produk secara async."""
    await _update_product_column_async(product_id, "name", name)


async def update_product_description_async(product_id: int, description: str) -> None:
    """Ubah deskripsi produk secara async."""
    await _update_product_column_async(product_id, "description", description)


async def update_product_price_async(product_id: int, price: int) -> None:
    """Ubah harga produk secara async."""
    await _update_product_column_async(product_id, "price", price)


async def update_product_stock_async(product_id: int, new_stock: int) -> None:
    """Ubah jumlah stok produk secara async."""
    await _update_product_column_async(product_id, "stock", new_stock)


async def adjust_product_stock_async(product_id: int, delta: int) -> int | None:
    """Tambah atau kurangi stok produk secara async."""
    async def _op(conn: aiosqlite.Connection) -> int | None:
        async with conn.execute("SELECT stock FROM products WHERE id = ?", (product_id,)) as cur:
            prod = await cur.fetchone()
        if not prod:
            return None
        current = prod["stock"]
        if current == -1:
            new_stock = max(0, delta) if delta > 0 else 0
        else:
            new_stock = max(0, current + delta)
        await _exec_write(
            conn, "UPDATE products SET stock = ? WHERE id = ?", (new_stock, product_id)
        )
        return new_stock

    new_stock = await _run_write(_op)
    invalidate_catalog_cache()
    return new_stock


async def delete_product_async(product_id: int) -> None:
    """Nonaktifkan atau hapus produk dari katalog secara async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        async with conn.execute(
            "SELECT COUNT(*) AS cnt FROM orders WHERE product_id = ?", (product_id,)
        ) as cur:
            row = await cur.fetchone()
        orders_cnt = row["cnt"] if row else 0

        if orders_cnt > 0:
            await _exec_write(
                conn, "UPDATE products SET is_active = 0 WHERE id = ?", (product_id,)
            )
        else:
            await _exec_write(
                conn, "DELETE FROM product_stocks WHERE product_id = ?", (product_id,)
            )
            await _exec_write(conn, "DELETE FROM products WHERE id = ?", (product_id,))

    await _run_write(_op)
    invalidate_catalog_cache()


# ── Async Helper: Stock Items ─────────────────────────────────────────────────

async def _sync_product_stock_count_locked(conn: aiosqlite.Connection, product_id: int) -> int:
    """Sinkronisasi kolom stock produk menggunakan koneksi yang sudah memegang _write_lock."""
    async with conn.execute("SELECT stock FROM products WHERE id = ?", (product_id,)) as cur:
        prod = await cur.fetchone()
    if not prod:
        return 0

    async with conn.execute(
        "SELECT COUNT(*) AS avail FROM product_stocks WHERE product_id = ? AND is_used = 0",
        (product_id,),
    ) as cur:
        avail_row = await cur.fetchone()
    avail = avail_row["avail"] if avail_row else 0

    if prod["stock"] != -1 or avail > 0:
        await _exec_write(conn, "UPDATE products SET stock = ? WHERE id = ?", (avail, product_id))
        return avail
    return -1


async def add_stock_items_async(product_id: int, items: list[str]) -> int:
    """Tambah satu atau beberapa item stok akun ke pool produk secara async."""
    clean_items = [it.strip() for it in items if it.strip()]
    if not clean_items:
        return 0

    async def _op(conn: aiosqlite.Connection) -> int:
        await _exec_write_many(
            conn,
            "INSERT INTO product_stocks (product_id, content, is_used) VALUES (?, ?, 0)",
            [(product_id, it) for it in clean_items],
        )
        await _sync_product_stock_count_locked(conn, product_id)
        return len(clean_items)

    count = await _run_write(_op)
    invalidate_catalog_cache()
    return count


async def get_available_stock_items_async(product_id: int) -> list[aiosqlite.Row]:
    """Ambil semua stok yang masih tersedia secara async."""
    return await _fetch_all(
        "SELECT * FROM product_stocks WHERE product_id = ? AND is_used = 0 ORDER BY id ASC",
        (product_id,),
    )


async def get_all_stock_items_async(product_id: int) -> list[aiosqlite.Row]:
    """Ambil semua stok (tersedia & terjual) secara async."""
    return await _fetch_all(
        "SELECT * FROM product_stocks WHERE product_id = ? ORDER BY is_used ASC, id ASC",
        (product_id,),
    )


async def get_stock_item_async(stock_id: int) -> aiosqlite.Row | None:
    """Ambil data satu item stok berdasarkan ID secara async."""
    return await _fetch_one("SELECT * FROM product_stocks WHERE id = ?", (stock_id,))


async def update_stock_item_content_async(stock_id: int, content: str) -> None:
    """Edit isi pesan info akun pada stok tertentu secara async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn, "UPDATE product_stocks SET content = ? WHERE id = ?", (content, stock_id)
        )

    await _run_write(_op)


async def delete_stock_item_async(stock_id: int) -> None:
    """Hapus satu item stok secara async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        async with conn.execute(
            "SELECT product_id FROM product_stocks WHERE id = ?", (stock_id,)
        ) as cur:
            row = await cur.fetchone()
        if row:
            product_id = row["product_id"]
            await _exec_write(conn, "DELETE FROM product_stocks WHERE id = ?", (stock_id,))
            await _sync_product_stock_count_locked(conn, product_id)

    await _run_write(_op)
    invalidate_catalog_cache()


async def claim_stock_item_async(product_id: int, order_id: int | None = None) -> str | None:
    """Ambil dan hapus 1 item stok ready (FIFO) secara async."""
    async def _op(conn: aiosqlite.Connection) -> str | None:
        async with conn.execute(
            "SELECT id, content FROM product_stocks WHERE product_id = ? AND is_used = 0 ORDER BY id ASC LIMIT 1",
            (product_id,),
        ) as cur:
            item = await cur.fetchone()
        if item:
            await _exec_write(conn, "DELETE FROM product_stocks WHERE id = ?", (item["id"],))
            content = item["content"]
        else:
            content = None
        await _sync_product_stock_count_locked(conn, product_id)
        return content

    content = await _run_write(_op)
    invalidate_catalog_cache()
    return content


async def reserve_stock_for_order_async(product_id: int, order_id: int, qty: int = 1) -> bool:
    """Kunci/reservasi sejumlah `qty` unit stok untuk order secara async."""
    if qty <= 0:
        return False

    async def _op(conn: aiosqlite.Connection) -> bool:
        async with conn.execute("SELECT stock FROM products WHERE id = ?", (product_id,)) as cur:
            prod = await cur.fetchone()
        if not prod:
            return False

        if prod["stock"] == -1:
            return True

        async with conn.execute(
            "SELECT id FROM product_stocks WHERE product_id = ? AND is_used = 0 ORDER BY id ASC LIMIT ?",
            (product_id, qty),
        ) as cur:
            pool_items = list(await cur.fetchall())

        if pool_items:
            if len(pool_items) < qty:
                return False
            item_ids = [it["id"] for it in pool_items]
            placeholders = ",".join("?" for _ in item_ids)
            await _exec_write(
                conn,
                f"UPDATE product_stocks SET is_used = 2, order_id = ? WHERE id IN ({placeholders})",
                [order_id] + item_ids,
            )
            await _sync_product_stock_count_locked(conn, product_id)
            return True
        if prod["stock"] >= qty:
            await _exec_write(
                conn,
                "UPDATE products SET stock = stock - ? WHERE id = ? AND stock >= ?",
                (qty, product_id, qty),
            )
            return True
        return False

    reserved = await _run_write(_op)
    if reserved:
        invalidate_catalog_cache()
    return reserved


async def claim_reserved_stock_items_async(
    product_id: int, order_id: int, qty: int = 1
) -> list[str]:
    """Klaim semua stok yang sudah di-reservasi untuk order ini secara async."""
    async def _op(conn: aiosqlite.Connection) -> list[str]:
        contents: list[str] = []
        async with conn.execute(
            "SELECT id, content FROM product_stocks WHERE order_id = ? AND is_used = 2 ORDER BY id ASC",
            (order_id,),
        ) as cur:
            items = list(await cur.fetchall())

        if items:
            item_ids = [it["id"] for it in items]
            placeholders = ",".join("?" for _ in item_ids)
            await _exec_write(
                conn, f"DELETE FROM product_stocks WHERE id IN ({placeholders})", item_ids
            )
            contents = [it["content"] for it in items]
        else:
            async with conn.execute(
                "SELECT id, content FROM product_stocks WHERE product_id = ? AND is_used = 0 ORDER BY id ASC LIMIT ?",
                (product_id, qty),
            ) as cur:
                fallback_items = list(await cur.fetchall())
            if fallback_items:
                f_ids = [it["id"] for it in fallback_items]
                placeholders = ",".join("?" for _ in f_ids)
                await _exec_write(
                    conn, f"DELETE FROM product_stocks WHERE id IN ({placeholders})", f_ids
                )
                contents = [it["content"] for it in fallback_items]

        await _sync_product_stock_count_locked(conn, product_id)
        return contents

    contents = await _run_write(_op)
    invalidate_catalog_cache()
    return contents


async def claim_reserved_stock_item_async(product_id: int, order_id: int) -> str | None:
    """Wrapper single-item untuk kompatibilitas secara async."""
    items = await claim_reserved_stock_items_async(product_id, order_id, qty=1)
    return items[0] if items else None


async def release_order_stock_async(order_ref: str) -> None:
    """Lepaskan / kembalikan stok yang di-reservasi jika order batal/gagal/kadaluarsa secara async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        async with conn.execute(
            "SELECT id, product_id, qty, status FROM orders WHERE order_ref = ?", (order_ref,)
        ) as cur:
            order = await cur.fetchone()
        if not order:
            return
        if order["status"] in ("PAID", "COMPLETED"):
            return

        order_id = order["id"]
        pid = order["product_id"]
        qty = order["qty"] if ("qty" in order.keys() and order["qty"]) else 1

        _, released_pool_count = await _exec_write(
            conn,
            "UPDATE product_stocks SET is_used = 0, order_id = NULL WHERE order_id = ? AND is_used = 2",
            (order_id,),
        )

        async with conn.execute("SELECT stock FROM products WHERE id = ?", (pid,)) as cur:
            prod = await cur.fetchone()
        if prod and prod["stock"] != -1 and released_pool_count == 0:
            await _exec_write(
                conn, "UPDATE products SET stock = stock + ? WHERE id = ?", (qty, pid)
            )

        await _sync_product_stock_count_locked(conn, pid)

    await _run_write(_op)
    invalidate_catalog_cache()


async def sync_product_stock_count_async(product_id: int) -> int:
    """Sinkronisasi kolom stock di tabel products secara async."""
    async def _op(conn: aiosqlite.Connection) -> int:
        return await _sync_product_stock_count_locked(conn, product_id)

    avail = await _run_write(_op)
    invalidate_catalog_cache()
    return avail


async def sync_all_products_stock_async() -> None:
    """Sinkronisasi stok semua produk aktif dalam satu transaksi async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        async with conn.execute("SELECT id, stock FROM products WHERE is_active = 1") as cur:
            prods = list(await cur.fetchall())
        async with conn.execute(
            """
            SELECT product_id,
                   SUM(CASE WHEN is_used = 0 THEN 1 ELSE 0 END) AS avail,
                   COUNT(*) AS total
            FROM product_stocks
            GROUP BY product_id
            """
        ) as cur:
            stock_rows = list(await cur.fetchall())

        stock_map = {r["product_id"]: (r["avail"] or 0, r["total"] or 0) for r in stock_rows}
        updates: list[tuple[int, int]] = []
        for p in prods:
            pid = p["id"]
            avail, total = stock_map.get(pid, (0, 0))
            if (p["stock"] != -1 or avail > 0 or total > 0) and p["stock"] != avail:
                updates.append((avail, pid))
        if updates:
            await _exec_write_many(conn, "UPDATE products SET stock = ? WHERE id = ?", updates)

    await _run_write(_op)
    invalidate_catalog_cache()


# ── Async Helper: Orders ──────────────────────────────────────────────────────

async def create_order_async(
    order_ref: str,
    user_id: int,
    product_id: int,
    qty: int,
    base_amount: int,
) -> int:
    """Buat order baru secara async dan kembalikan ID-nya."""
    async def _op(conn: aiosqlite.Connection) -> int:
        lastrowid, _ = await _exec_write(
            conn,
            """
            INSERT INTO orders (order_ref, user_id, product_id, qty, base_amount)
            VALUES (?, ?, ?, ?, ?)
            """,
            (order_ref, user_id, product_id, qty, base_amount),
        )
        return lastrowid

    return await _run_write(_op)


async def update_order_paykita_async(
    order_ref: str,
    paykita_id: str,
    final_amount: int | None,
    qris_data: str | None,
    checkout_url: str | None,
    payment_info: str,
) -> None:
    """Simpan data PayKita ke order secara async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn,
            """
            UPDATE orders
            SET paykita_id   = ?,
                final_amount = ?,
                qris_data    = ?,
                checkout_url = ?,
                payment_info = ?
            WHERE order_ref = ?
            """,
            (paykita_id, final_amount, qris_data, checkout_url, payment_info, order_ref),
        )

    await _run_write(_op)


async def update_order_status_async(order_ref: str, status: str) -> None:
    """Perbarui status order secara async."""
    now = datetime.now(timezone.utc).isoformat()

    async def _op(conn: aiosqlite.Connection) -> None:
        if status == "PAID":
            await _exec_write(
                conn,
                "UPDATE orders SET status = ?, paid_at = ? WHERE order_ref = ?",
                (status, now, order_ref),
            )
        elif status == "COMPLETED":
            await _exec_write(
                conn,
                "UPDATE orders SET status = ?, completed_at = ? WHERE order_ref = ?",
                (status, now, order_ref),
            )
        else:
            await _exec_write(
                conn,
                "UPDATE orders SET status = ? WHERE order_ref = ?",
                (status, order_ref),
            )

    await _run_write(_op)


async def mark_order_processing_if_pending_async(order_ref: str) -> bool:
    """Atomic idempotency guard secara async: klaim order PENDING menjadi PROCESSING."""
    now = datetime.now(timezone.utc).isoformat()

    async def _op(conn: aiosqlite.Connection) -> bool:
        _, rowcount = await _exec_write(
            conn,
            "UPDATE orders SET status = 'PROCESSING', paid_at = ? "
            "WHERE order_ref = ? AND status = 'PENDING'",
            (now, order_ref),
        )
        return rowcount > 0

    return await _run_write(_op)


async def get_user_pending_order_count_async(user_db_id: int) -> int:
    """Hitung jumlah order PENDING milik user secara async."""
    row = await _fetch_one(
        "SELECT COUNT(*) AS cnt FROM orders WHERE user_id = ? AND status = 'PENDING'",
        (user_db_id,),
    )
    return row["cnt"] if row else 0


async def update_order_fulfillment_async(order_ref: str, fulfillment: str) -> None:
    """Simpan hasil fulfillment ke order dan tandai COMPLETED secara async."""
    now = datetime.now(timezone.utc).isoformat()

    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn,
            "UPDATE orders SET fulfillment = ?, status = 'COMPLETED', completed_at = ? WHERE order_ref = ?",
            (fulfillment, now, order_ref),
        )

    await _run_write(_op)


async def get_order_by_ref_async(order_ref: str) -> aiosqlite.Row | None:
    """Ambil order berdasarkan order_ref secara async."""
    return await _fetch_one("SELECT * FROM orders WHERE order_ref = ?", (order_ref,))


async def get_order_by_paykita_id_async(paykita_id: str) -> aiosqlite.Row | None:
    """Ambil order berdasarkan paykita_id secara async."""
    return await _fetch_one("SELECT * FROM orders WHERE paykita_id = ?", (paykita_id,))


async def update_order_telegram_msg_async(order_ref: str, chat_id: int, message_id: int) -> None:
    """Simpan chat_id dan message_id pesan order Telegram secara async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn,
            "UPDATE orders SET chat_id = ?, message_id = ? WHERE order_ref = ?",
            (chat_id, message_id, order_ref),
        )

    await _run_write(_op)


async def update_order_channel_invoice_async(order_ref: str, message_id: int) -> None:
    """Simpan message_id invoice yang berhasil diposting ke channel."""
    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn,
            "UPDATE orders SET channel_invoice_msg_id = ? WHERE order_ref = ?",
            (message_id, order_ref),
        )

    await _run_write(_op)


async def get_recent_paid_orders_async(limit: int = 10) -> list[aiosqlite.Row]:
    """Ambil daftar order lunas terbaru beserta nama produk dan status invoice channel."""
    return await _fetch_all(
        """
        SELECT o.*, COALESCE(p.name, 'Produk') AS product_name
        FROM orders o
        LEFT JOIN products p ON o.product_id = p.id
        WHERE o.status IN ('PAID', 'COMPLETED')
        ORDER BY o.id DESC
        LIMIT ?
        """,
        (limit,),
    )


async def get_pending_orders_with_msg_async() -> list[aiosqlite.Row]:
    """Ambil order PENDING dengan paykita_id dan pesan Telegram secara async."""
    return await _fetch_all(
        """
        SELECT * FROM orders
        WHERE status = 'PENDING'
          AND paykita_id IS NOT NULL
          AND chat_id IS NOT NULL
          AND message_id IS NOT NULL
        ORDER BY created_at DESC
        """
    )


async def get_pending_orders_for_sweep_async() -> list[aiosqlite.Row]:
    """Ambil semua order PENDING untuk diperiksa oleh payment sweeper secara async."""
    return await _fetch_all(
        "SELECT * FROM orders WHERE status = 'PENDING' ORDER BY created_at DESC"
    )


async def get_sold_order_count_async(product_id: int) -> int:
    """Hitung jumlah order terjual/diproses untuk produk tertentu secara async."""
    row = await _fetch_one(
        "SELECT COUNT(*) AS cnt FROM orders WHERE product_id = ? AND status IN ('COMPLETED', 'PAID', 'PROCESSING')",
        (product_id,),
    )
    return row["cnt"] if row else 0


async def get_user_orders_async(user_db_id: int, limit: int = 10) -> list[aiosqlite.Row]:
    """Ambil daftar order terbaru milik pengguna secara async."""
    return await _fetch_all(
        """
        SELECT o.*, p.name AS product_name
        FROM orders o
        JOIN products p ON o.product_id = p.id
        WHERE o.user_id = ?
        ORDER BY o.created_at DESC
        LIMIT ?
        """,
        (user_db_id, limit),
    )


# ── Async Helper: Persistent Admin State ─────────────────────────────────────

async def set_admin_state_async(telegram_id: int, state: str, data: dict | None = None) -> None:
    """Simpan state admin ke database secara async."""
    now = datetime.now(timezone.utc).isoformat()
    data_json = json.dumps(data) if data else "{}"

    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn,
            """
            INSERT INTO admin_states (telegram_id, state, data, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(telegram_id) DO UPDATE SET state = excluded.state, data = excluded.data, updated_at = excluded.updated_at
            """,
            (telegram_id, state, data_json, now),
        )

    await _run_write(_op)


async def get_admin_state_async(telegram_id: int) -> tuple[str, dict]:
    """Ambil state admin yang aktif dari database secara async."""
    row = await _fetch_one(
        "SELECT state, data FROM admin_states WHERE telegram_id = ?", (telegram_id,)
    )
    if row:
        try:
            data = json.loads(row["data"]) if row["data"] else {}
        except Exception:
            data = {}
        return row["state"], data
    return "", {}


async def clear_admin_state_async(telegram_id: int) -> None:
    """Hapus state admin dari database secara async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(conn, "DELETE FROM admin_states WHERE telegram_id = ?", (telegram_id,))

    await _run_write(_op)


# ── Async Helper: Persistent Media Cache ──────────────────────────────────────

async def get_media_cache_async(key: str) -> dict[str, Any] | None:
    """Ambil entri media_cache berdasarkan key secara async."""
    row = await _fetch_one(
        "SELECT key, file_id, mtime, updated_at FROM media_cache WHERE key = ?", (key,)
    )
    return dict(row) if row else None


async def set_media_cache_async(key: str, file_id: str, mtime: float | None = None) -> None:
    """Simpan atau perbarui entri media_cache secara async."""
    now = datetime.now(timezone.utc).isoformat()

    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn,
            """
            INSERT INTO media_cache (key, file_id, mtime, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET
                file_id    = excluded.file_id,
                mtime      = excluded.mtime,
                updated_at = excluded.updated_at
            """,
            (key, file_id, mtime, now),
        )

    await _run_write(_op)


# ── Async Helper: Broadcast Jobs ──────────────────────────────────────────────

async def create_broadcast_job_async(
    admin_id: int,
    message_text: str,
    total_users: int = 0,
) -> int:
    """Buat job broadcast baru dengan status RUNNING secara async."""
    async def _op(conn: aiosqlite.Connection) -> int:
        lastrowid, _ = await _exec_write(
            conn,
            """
            INSERT INTO broadcast_jobs (admin_id, message_text, status, total_users)
            VALUES (?, ?, 'RUNNING', ?)
            """,
            (admin_id, message_text, total_users),
        )
        return lastrowid

    return await _run_write(_op)


async def get_broadcast_job_async(job_id: int) -> dict[str, Any] | None:
    """Ambil detail satu job broadcast berdasarkan ID secara async."""
    row = await _fetch_one("SELECT * FROM broadcast_jobs WHERE id = ?", (job_id,))
    return dict(row) if row else None


async def get_running_broadcast_jobs_async() -> list[dict[str, Any]]:
    """Ambil semua job broadcast yang masih berstatus RUNNING secara async."""
    rows = await _fetch_all(
        "SELECT * FROM broadcast_jobs WHERE status = 'RUNNING' ORDER BY id ASC"
    )
    return [dict(row) for row in rows]


async def update_broadcast_checkpoint_async(
    job_id: int,
    last_user_id: int,
    sent_count: int,
    fail_count: int,
) -> None:
    """Perbarui checkpoint progres job broadcast secara async."""
    async def _op(conn: aiosqlite.Connection) -> None:
        await _exec_write(
            conn,
            """
            UPDATE broadcast_jobs
            SET last_user_id = ?, sent_count = ?, fail_count = ?
            WHERE id = ?
            """,
            (last_user_id, sent_count, fail_count, job_id),
        )

    await _run_write(_op)


async def finish_broadcast_job_async(
    job_id: int,
    status: str = "COMPLETED",
    last_user_id: int | None = None,
    sent_count: int | None = None,
    fail_count: int | None = None,
) -> None:
    """Tandai job broadcast selesai (COMPLETED/CANCELLED) secara async."""
    now = datetime.now(timezone.utc).isoformat()

    async def _op(conn: aiosqlite.Connection) -> None:
        set_clauses = ["status = ?", "finished_at = ?"]
        params: list[Any] = [status, now]
        if last_user_id is not None:
            set_clauses.append("last_user_id = ?")
            params.append(last_user_id)
        if sent_count is not None:
            set_clauses.append("sent_count = ?")
            params.append(sent_count)
        if fail_count is not None:
            set_clauses.append("fail_count = ?")
            params.append(fail_count)
        params.append(job_id)

        await _exec_write(
            conn,
            f"UPDATE broadcast_jobs SET {', '.join(set_clauses)} WHERE id = ?",
            params,
        )

    await _run_write(_op)
