from __future__ import annotations

"""
bot.py - Telegram Bot menggunakan python-telegram-bot v20+

Handler:
  /start         - Sambutan + menu utama
  /products      - Daftar produk
  /status <ref>  - Cek status pesanan
  Callback query - Navigasi menu, detail produk, pembelian
"""

import sys
import os
import io
import asyncio
import contextvars
import threading
import logging
import uuid
import json
import re
import html
from typing import Any
from datetime import datetime, timedelta, timezone
import qrcode
from PIL import Image, ImageDraw, ImageFilter, ImageFont
from telegram import (
    Update,
    Bot,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
    BotCommand,
    BotCommandScopeDefault,
    BotCommandScopeChat,
)
from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    ContextTypes,
    MessageHandler,
    filters,
)
from telegram.constants import ParseMode
from telegram.error import NetworkError, RetryAfter, TimedOut
from telegram.request import HTTPXRequest

import config
import database as db
import paykita
from broadcaster import BroadcastAlreadyRunningError, BroadcastManager
from outbound import PriorityOutboundLimiter

logger = logging.getLogger(__name__)

# Referensi global ke Application (dipakai saat bot.py berjalan)
_app: Application | None = None
# Standalone Bot client (dipakai oleh webhook.py jika dijalankan terpisah dari bot.py)
_standalone_bot: Bot | None = None
_standalone_bot_lock: asyncio.Lock | None = None
_standalone_bot_lock_loop: asyncio.AbstractEventLoop | None = None
# Strong references untuk task background (mis. invoice channel) agar tidak di-GC & error tercatat
_background_tasks: set[asyncio.Task[Any]] = set()
# Embedded FastAPI/Uvicorn webhook server (dijalankan otomatis bersama bot.py)
_webhook_server: Any = None
_webhook_task: asyncio.Task | None = None
# Centralized payment sweeper task & stop signal
_payment_sweeper_task: asyncio.Task | None = None
_payment_sweeper_stop_event: asyncio.Event | None = None
_SWEEPER_INTERVAL_SECONDS = 12
_SWEEPER_CONCURRENCY = 5
# Outbound priority limiter & persistent broadcast engine
_outbound_limiter: PriorityOutboundLimiter | None = None
_broadcast_manager: BroadcastManager | None = None


def _build_telegram_request() -> HTTPXRequest:
    """Bangun HTTPXRequest dengan pool dan timeout yang tangguh untuk media/upload."""
    return HTTPXRequest(
        connection_pool_size=32,
        pool_timeout=10.0,
        connect_timeout=10.0,
        read_timeout=20.0,
        write_timeout=20.0,
    )


def _get_standalone_bot_lock() -> asyncio.Lock:
    """Ambil lock inisialisasi standalone Bot untuk event loop yang sedang aktif."""
    global _standalone_bot_lock, _standalone_bot_lock_loop
    loop = asyncio.get_running_loop()
    if _standalone_bot_lock is None or _standalone_bot_lock_loop is not loop:
        _standalone_bot_lock = asyncio.Lock()
        _standalone_bot_lock_loop = loop
    return _standalone_bot_lock


def _on_background_task_done(task: asyncio.Task[Any]) -> None:
    """Lepas referensi task selesai dan catat exception yang tidak tertangani."""
    _background_tasks.discard(task)
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.error("Background task %s gagal: %s", task.get_name(), exc, exc_info=exc)


def _schedule_background_task(coro, *, name: str = ""):
    """Jadwalkan task background dengan strong reference dan pelaporan error."""
    if _app is not None:
        task = _app.create_task(coro)
    else:
        task = asyncio.create_task(coro, name=name or None)
    if isinstance(task, asyncio.Task):
        _background_tasks.add(task)
        task.add_done_callback(_on_background_task_done)
    return task


async def _drain_background_tasks(timeout: float = 5.0) -> None:
    """Tunggu task background aktif (mis. pengiriman invoice) selesai sebelum shutdown."""
    pending = [t for t in list(_background_tasks) if not t.done()]
    if not pending:
        return
    try:
        await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), timeout=timeout)
    except (asyncio.TimeoutError, TimeoutError):
        logger.warning("Timeout menunggu %d background task selesai saat shutdown.", len(pending))


async def _dispatch_priority_high(coro_factory, *, retry_on_flood: bool = False):
    """Jalankan panggilan Telegram interaktif melalui lane prioritas tinggi (P0)."""
    if _outbound_limiter is not None:
        return await _outbound_limiter.run(
            priority=0,
            coro_factory=coro_factory,
            retry_on_flood=retry_on_flood,
        )
    return await coro_factory()


async def _get_bot() -> Bot:
    """Ambil Bot dari Application jika aktif, atau buat standalone Bot secara aman & terserialisasi."""
    global _standalone_bot
    if _app is not None:
        return _app.bot
    if _standalone_bot is not None:
        return _standalone_bot

    async with _get_standalone_bot_lock():
        if _app is not None:
            return _app.bot
        if _standalone_bot is None:
            candidate = Bot(
                token=config.TELEGRAM_BOT_TOKEN,
                request=_build_telegram_request(),
            )
            try:
                await candidate.initialize()
            except BaseException:
                try:
                    await candidate.shutdown()
                except Exception:
                    pass
                raise
            _standalone_bot = candidate
        return _standalone_bot


async def close_standalone_bot() -> None:
    """Tutup standalone Bot client saat webhook server shutdown."""
    global _standalone_bot, _standalone_bot_lock, _standalone_bot_lock_loop
    await _drain_background_tasks()
    if _standalone_bot is not None:
        await _standalone_bot.shutdown()
        _standalone_bot = None
    _standalone_bot_lock = None
    _standalone_bot_lock_loop = None

# ══════════════════════════════════════════════════════════════════════════════
# ── Terminal ANSI Colors & Beautiful Logger ───────────────────────────────────
# ══════════════════════════════════════════════════════════════════════════════

# Aktifkan VT100 ANSI sequences di Windows console
if sys.platform == "win32":
    os.system("")

C_RESET   = "\033[0m"
C_BOLD    = "\033[1m"
C_DIM     = "\033[2m"
C_CYAN    = "\033[96m"
C_GREEN   = "\033[92m"
C_YELLOW  = "\033[93m"
C_RED     = "\033[91m"
C_MAGENTA = "\033[95m"
C_BLUE    = "\033[94m"
C_WHITE   = "\033[97m"

def _user_tag(user) -> str:
    """Format string identitas pengguna: @username (ID) atau FullName (ID)."""
    if not user:
        return "Unknown"
    username = getattr(user, "username", None)
    full_name = getattr(user, "full_name", None) or "User"
    uname = f"@{username}" if username else full_name
    return f"{uname} ({user.id})"

def log_customer(user, message: str) -> None:
    """Log aksi/pesan dari Customer."""
    now = datetime.now().strftime("%H:%M:%S")
    u_str = _user_tag(user)
    print(f"{C_DIM}{now}{C_RESET} {C_CYAN}{C_BOLD}[👤 CUSTOMER]{C_RESET} {C_WHITE}{u_str}{C_RESET}: {message}")

def log_admin(user, message: str) -> None:
    """Log aksi/perintah dari Admin/Owner."""
    now = datetime.now().strftime("%H:%M:%S")
    u_str = _user_tag(user)
    print(f"{C_DIM}{now}{C_RESET} {C_MAGENTA}{C_BOLD}[👑 ADMIN]{C_RESET} {C_WHITE}{u_str}{C_RESET}: {message}")

def log_order(message: str) -> None:
    """Log pembuatan pesanan."""
    now = datetime.now().strftime("%H:%M:%S")
    print(f"{C_DIM}{now}{C_RESET} {C_YELLOW}{C_BOLD}[🛍️ ORDER]{C_RESET} {message}")

def log_payment(message: str) -> None:
    """Log pembayaran berhasil."""
    now = datetime.now().strftime("%H:%M:%S")
    print(f"{C_DIM}{now}{C_RESET} {C_GREEN}{C_BOLD}[💳 PAYMENT]{C_RESET} {message}")

def log_invoice(message: str) -> None:
    """Log struk/invoice dikirim ke channel."""
    now = datetime.now().strftime("%H:%M:%S")
    print(f"{C_DIM}{now}{C_RESET} {C_BLUE}{C_BOLD}[📢 INVOICE]{C_RESET} {message}")

def log_error(title: str, detail: str | Exception = "") -> None:
    """Log error yang mencolok dan jelas."""
    now = datetime.now().strftime("%H:%M:%S")
    print(f"{C_DIM}{now}{C_RESET} {C_RED}{C_BOLD}[❌ ERROR]{C_RESET} {C_RED}{title}{C_RESET} {C_DIM}{detail}{C_RESET}")

def print_startup_banner() -> None:
    """Tampilkan banner startup yang keren di terminal."""
    webhook_enabled = os.getenv("ENABLE_WEBHOOK", "true").strip().lower() not in ("0", "false", "no")
    webhook_info = (
        f"{C_GREEN}Active ({config.WEBHOOK_HOST}:{config.WEBHOOK_PORT}){C_RESET}"
        if (webhook_enabled and config.WEBHOOK_PORT > 0)
        else f"{C_YELLOW}Disabled{C_RESET}"
    )
    banner = f"""
{C_CYAN}{C_BOLD}╔══════════════════════════════════════════════════════════════╗
║              ⚡ SONEL STORE AUTO-ORDER BOT ⚡                ║
║                 Real-Time QRIS PayKita v2.0                  ║
╚══════════════════════════════════════════════════════════════╝{C_RESET}
{C_DIM}┌──────────────────────────────────────────────────────────────┐{C_RESET}
  {C_GREEN}●{C_RESET} {C_BOLD}Status Bot{C_RESET}    : {C_GREEN}Active & Listening (Polling){C_RESET}
  {C_GREEN}●{C_RESET} {C_BOLD}Webhook Server{C_RESET}: {webhook_info}
  {C_MAGENTA}👑{C_RESET} {C_BOLD}Owner ID{C_RESET}      : {C_WHITE}{config.ADMIN_TELEGRAM_ID}{C_RESET}
  {C_BLUE}📢{C_RESET} {C_BOLD}Channel{C_RESET}       : {C_CYAN}{config.FORCE_SUB_CHANNEL}{C_RESET}
  {C_YELLOW}💾{C_RESET} {C_BOLD}Database{C_RESET}      : {C_WHITE}{config.DB_PATH}{C_RESET}
  {C_GREEN}💳{C_RESET} {C_BOLD}Gateway{C_RESET}       : {C_GREEN}PayKita QRIS Dynamic{C_RESET}
{C_DIM}└──────────────────────────────────────────────────────────────┘{C_RESET}
"""
    print(banner)


# ══════════════════════════════════════════════════════════════════════════════
# ── Telegram Message Effects & Banner Assets ──────────────────────────────────
EFFECT_FIRE = "5104841245755180586"      # 🔥 Efek partikel api di sekitar pesan / layar
EFFECT_PARTY = "5046509860389126442"     # 🎉 Efek kembang api / celebration burst
MENU_IMAGE_PATH = os.path.join(os.path.dirname(__file__), "menu.png")
_MENU_CACHE_KEY = "menu_banner"
_menu_photo_cache: dict[str, Any] = {"mtime": None, "bytes": None, "file_id": None}


def _read_file_bytes(path: str) -> bytes:
    """Baca file biner dari disk (untuk dijalankan via asyncio.to_thread)."""
    with open(path, "rb") as f:
        return f.read()


async def _get_menu_photo_source_async() -> str | bytes | None:
    """Ambil file_id cache (RAM -> DB media_cache) atau bytes menu.png secara async."""
    if not os.path.exists(MENU_IMAGE_PATH):
        return None
    mtime = os.path.getmtime(MENU_IMAGE_PATH)

    if _menu_photo_cache.get("mtime") == mtime and _menu_photo_cache.get("file_id"):
        return _menu_photo_cache["file_id"]

    cached = None
    if db._async_conn is not None:
        try:
            cached = await db.get_media_cache_async(_MENU_CACHE_KEY)
        except Exception:
            cached = None

    if cached and cached.get("mtime") == mtime and cached.get("file_id"):
        _menu_photo_cache["mtime"] = mtime
        _menu_photo_cache["file_id"] = cached["file_id"]
        _menu_photo_cache["bytes"] = None
        return cached["file_id"]

    if _menu_photo_cache.get("mtime") != mtime or _menu_photo_cache.get("bytes") is None:
        _menu_photo_cache["bytes"] = await asyncio.to_thread(_read_file_bytes, MENU_IMAGE_PATH)
        _menu_photo_cache["mtime"] = mtime
        _menu_photo_cache["file_id"] = None

    return _menu_photo_cache.get("file_id") or _menu_photo_cache.get("bytes")


async def _send_menu_photo(
    bot_or_msg: Any,
    text: str,
    reply_markup: InlineKeyboardMarkup,
    chat_id: int,
    effect_id: str | None = None,
) -> bool:
    """Kirim menu utama bergambar menu.png memakai file_id cache atau fallback bytes."""
    source = await _get_menu_photo_source_async()
    if source is None:
        return False

    prev_file_id = _menu_photo_cache.get("file_id")
    curr_mtime = _menu_photo_cache.get("mtime")

    async def _dispatch(photo_arg: str | bytes, with_effect: bool) -> Any:
        kwargs: dict[str, Any] = {
            "caption": text,
            "reply_markup": reply_markup,
            "parse_mode": ParseMode.HTML,
        }
        if with_effect and effect_id:
            kwargs["message_effect_id"] = effect_id
        if hasattr(bot_or_msg, "reply_photo"):
            return await bot_or_msg.reply_photo(photo=photo_arg, **kwargs)
        return await bot_or_msg.send_photo(chat_id=chat_id, photo=photo_arg, **kwargs)

    sent = None
    try:
        sent = await _dispatch(source, with_effect=bool(effect_id))
    except Exception:
        # Pisahkan kegagalan message_effect_id dari invalidasi file_id
        if effect_id:
            try:
                sent = await _dispatch(source, with_effect=False)
            except Exception:
                sent = None
        if sent is None and isinstance(source, str):
            _menu_photo_cache["file_id"] = None
            fallback_bytes = _menu_photo_cache.get("bytes")
            if fallback_bytes is None and os.path.exists(MENU_IMAGE_PATH):
                fallback_bytes = await asyncio.to_thread(_read_file_bytes, MENU_IMAGE_PATH)
                _menu_photo_cache["bytes"] = fallback_bytes
            if fallback_bytes:
                try:
                    sent = await _dispatch(fallback_bytes, with_effect=False)
                except Exception:
                    return False
            else:
                return False
        elif sent is None:
            return False

    if sent and getattr(sent, "photo", None):
        new_file_id = sent.photo[-1].file_id
        _menu_photo_cache["file_id"] = new_file_id
        if new_file_id and (new_file_id != prev_file_id or isinstance(source, bytes)):
            if db._async_conn is not None:
                try:
                    await db.set_media_cache_async(_MENU_CACHE_KEY, new_file_id, curr_mtime)
                except Exception:
                    pass
    return sent is not None


async def _send_with_effect(
    bot_or_msg: Any,
    text: str,
    reply_markup: InlineKeyboardMarkup | None = None,
    parse_mode: str | ParseMode = ParseMode.HTML,
    effect_id: str | None = None,
    chat_id: int | None = None,
    photo_path: str | None = None,
):
    """
    Kirim pesan teks atau foto dengan efek partikel native Telegram (Message Effect ID).
    Jika effect_id tidak didukung / terjadi error effect, fallback kirim normal.
    """
    if photo_path and os.path.exists(photo_path):
        kwargs = {
            "caption": text,
            "reply_markup": reply_markup,
            "parse_mode": parse_mode,
        }
        if effect_id:
            kwargs["message_effect_id"] = effect_id

        try:
            with open(photo_path, "rb") as f:
                if hasattr(bot_or_msg, "reply_photo"):
                    return await bot_or_msg.reply_photo(photo=f, **kwargs)
                elif hasattr(bot_or_msg, "send_photo"):
                    return await bot_or_msg.send_photo(chat_id=chat_id, photo=f, **kwargs)
        except Exception as e:
            kwargs.pop("message_effect_id", None)
            with open(photo_path, "rb") as f:
                if hasattr(bot_or_msg, "reply_photo"):
                    return await bot_or_msg.reply_photo(photo=f, **kwargs)
                elif hasattr(bot_or_msg, "send_photo"):
                    return await bot_or_msg.send_photo(chat_id=chat_id, photo=f, **kwargs)

    # Kirim pesan teks jika tanpa foto
    kwargs = {
        "text": text,
        "reply_markup": reply_markup,
        "parse_mode": parse_mode,
    }
    if effect_id:
        kwargs["message_effect_id"] = effect_id

    try:
        if hasattr(bot_or_msg, "reply_text"):
            return await bot_or_msg.reply_text(**kwargs)
        elif hasattr(bot_or_msg, "send_message"):
            return await bot_or_msg.send_message(chat_id=chat_id, **kwargs)
    except Exception as e:
        # Fallback tanpa effect jika bot/chat tidak mendukung message_effect_id
        kwargs.pop("message_effect_id", None)
        if hasattr(bot_or_msg, "reply_text"):
            return await bot_or_msg.reply_text(**kwargs)
        elif hasattr(bot_or_msg, "send_message"):
            return await bot_or_msg.send_message(chat_id=chat_id, **kwargs)


def generate_qris_image(qris_string: str) -> io.BytesIO:
    """Generate QRIS image as JPEG BytesIO."""
    qr = qrcode.QRCode(
        version=None,
        error_correction=qrcode.constants.ERROR_CORRECT_M,
        box_size=10,
        border=2,
    )
    qr.add_data(qris_string)
    qr.make(fit=True)
    img = qr.make_image(fill_color="black", back_color="white").convert("RGB")
    bio = io.BytesIO()
    bio.name = "QRIS.png"
    img.save(bio, "PNG")
    bio.seek(0)
    return bio


async def generate_qris_image_async(qris_string: str) -> io.BytesIO:
    """Offload synchronous QRIS image generation to a worker thread."""
    return await asyncio.to_thread(generate_qris_image, qris_string)


def _is_protected_message(message: Any) -> bool:
    """Cek apakah pesan adalah invoice sukses atau tagihan QRIS yang tidak boleh ditimpa/dihapus."""
    if not message:
        return False
    msg_txt = getattr(message, "text", None) or ""
    if msg_txt and any(k in msg_txt for k in (
        "PEMBAYARAN DITERIMA",
        "INFORMASI / DETAIL AKUN",
        "PAID (SELESAI)",
        "Pesanan Selesai",
        "Terima kasih telah berbelanja",
        "Detail Akun / Lisensi:",
        "Pembayaran Berhasil!",
    )):
        return True
    cap_txt = getattr(message, "caption", None) or ""
    if cap_txt and any(k in cap_txt for k in (
        "Tagihan Pembayaran QRIS",
        "Total Bayar:",
        "Order ID:",
        "Pembayaran Berhasil!",
        "Detail Akun / Lisensi:",
    )):
        return True
    return False


async def _safe_edit_or_send_text(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    text: str,
    reply_markup: InlineKeyboardMarkup | None = None,
    parse_mode: str = ParseMode.HTML,
    force_new: bool = False,
) -> Any:
    """
    Helper untuk menampilkan teks menu:
    - Jika force_new=True, atau pesan sebelumnya adalah FOTO, atau pesan sebelumnya adalah
      INVOICE PEMBAYARAN SUKSES / PESANAN SELESAI (agar info akun pembeli tetap aman & tidak terhapus):
      Kirim menu baru sebagai pesan teks baru di bawahnya.
    - Selain itu: edit pesan di tempat.
    """
    query = update.callback_query
    if query and query.message:
        is_invoice = _is_protected_message(query.message)

        if force_new or is_invoice or (query.data and ":new" in query.data):
            # Pesan invoice / info akun tetap dipertahankan, kirim pesan menu baru di bawahnya
            return await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=text,
                reply_markup=reply_markup,
                parse_mode=parse_mode,
            )

        try:
            if query.message.photo or query.message.animation:
                try:
                    edited = await query.edit_message_caption(caption=text, reply_markup=reply_markup, parse_mode=parse_mode)
                    return edited if hasattr(edited, "message_id") else query.message
                except Exception:
                    # Fallback: kirim pesan baru jika caption tidak bisa di-edit
                    return await context.bot.send_message(
                        chat_id=update.effective_chat.id,
                        text=text,
                        reply_markup=reply_markup,
                        parse_mode=parse_mode,
                    )
            else:
                edited = await query.edit_message_text(text, reply_markup=reply_markup, parse_mode=parse_mode)
                return edited if hasattr(edited, "message_id") else query.message
        except Exception as err:
            if "Message is not modified" not in str(err):
                logger.warning("_safe_edit_or_send_text error: %s", err)
                return await context.bot.send_message(
                    chat_id=update.effective_chat.id,
                    text=text,
                    reply_markup=reply_markup,
                    parse_mode=parse_mode,
                )
            return query.message
    elif update.message:
        return await update.message.reply_text(text, reply_markup=reply_markup, parse_mode=parse_mode)
    return None


def _fmt_rupiah(amount: int) -> str:
    """Format angka ke format Rupiah. Contoh: 45000 → Rp 45.000"""
    return f"Rp {amount:,.0f}".replace(",", ".")


def _make_order_ref() -> str:
    """Buat referensi order unik. Contoh: ORD-20260825-A1B2"""
    now = datetime.now(timezone.utc).strftime("%Y%m%d")
    uid = uuid.uuid4().hex[:6].upper()
    return f"ORD-{now}-{uid}"


def _status_emoji(status: str) -> str:
    return {
        "PENDING":    "⏳",
        "PAID":       "✅",
        "PROCESSING": "⚙️",
        "COMPLETED":  "🎉",
        "FAILED":     "❌",
        "EXPIRED":    "🕐",
    }.get(status, "❓")


def _is_admin(user_id: int) -> bool:
    """Periksa apakah user adalah Owner / Admin."""
    return user_id == config.ADMIN_TELEGRAM_ID


# ── Anti-Spam & Rate Limiting ─────────────────────────────────────────────────
_user_action_history: dict[int, list[float]] = {}
_RATE_LIMIT_ACTIONS = 6     # Maksimal aksi
_RATE_LIMIT_WINDOW = 2.0    # Jendela waktu dalam detik

def _check_rate_limit(user_id: int) -> bool:
    """Mencegah flooding / spam klik dari user non-admin. Return True jika request diizinkan."""
    if _is_admin(user_id):
        return True
    now = datetime.now(timezone.utc).timestamp()
    history = _user_action_history.setdefault(user_id, [])
    # Bersihkan timestamps di luar rentang window waktu
    history = [t for t in history if now - t < _RATE_LIMIT_WINDOW]
    _user_action_history[user_id] = history
    if len(history) >= _RATE_LIMIT_ACTIONS:
        return False
    history.append(now)
    return True


def _build_main_menu_keyboard(user_id: int) -> InlineKeyboardMarkup:
    """Buat keyboard menu utama yang rapi dan compact."""
    buttons = [
        [InlineKeyboardButton("🛍️ Produk", callback_data="menu:products")],
        [InlineKeyboardButton("ℹ️ Bantuan", callback_data="menu:help")],
    ]
    if _is_admin(user_id):
        buttons.append([InlineKeyboardButton("⚙️ Panel Owner", callback_data="admin:stock")])
    return InlineKeyboardMarkup(buttons)


def _build_main_menu_text(user: Any) -> str:
    """Format teks sambutan menu utama yang modern dan bersih."""
    first_name_esc = html.escape(user.first_name) if (user and user.first_name) else "Kak"
    return (
        f"👋 Halo, <b>{first_name_esc}</b>!\n\n"
        f"Selamat datang di <b>Sonel Store</b>.\n"
        f"<blockquote>⚡ Layanan Auto-Order 24/7\n"
        f"💳 Pembayaran QRIS Instan &amp; Otomatis</blockquote>\n"
        f"Silakan pilih menu di bawah untuk mulai:"
    )


_BTN_CATALOG_REFRESH = "🔄 Refresh"
_BTN_MAIN_MENU = "🏠 Menu Utama"


def _build_product_reply_keyboard(products: list) -> ReplyKeyboardMarkup:
    """Buat ReplyKeyboardMarkup angka produk di area input pesan bawah."""
    rows: list[list[KeyboardButton]] = []
    row: list[KeyboardButton] = []
    for idx in range(1, len(products) + 1):
        row.append(KeyboardButton(str(idx)))
        if len(row) == 4:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([KeyboardButton(_BTN_CATALOG_REFRESH), KeyboardButton(_BTN_MAIN_MENU)])
    return ReplyKeyboardMarkup(
        rows,
        resize_keyboard=True,
        one_time_keyboard=False,
        input_field_placeholder="Tap atau ketik nomor produk...",
    )


async def _clear_reply_keyboard(
    bot: Bot,
    chat_id: int,
    context: ContextTypes.DEFAULT_TYPE,
    force: bool = False,
) -> None:
    """Hapus ReplyKeyboard angka produk secara senyap saat keluar dari katalog."""
    was_active = context.user_data.pop("has_reply_kb", False)
    if not (was_active or force):
        return
    try:
        tmp = await bot.send_message(
            chat_id=chat_id,
            text=".",
            reply_markup=ReplyKeyboardRemove(),
            disable_notification=True,
        )
        await tmp.delete()
    except Exception:
        pass


async def _clear_admin_state(user_id: int | None, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Bersihkan state input admin di memory dan database."""
    context.user_data.pop("admin_state", None)
    context.user_data.pop("new_product", None)
    context.user_data.pop("broadcast_text", None)
    if user_id:
        await db.clear_admin_state_async(user_id)


# ══════════════════════════════════════════════════════════════════════════════
# COMMAND HANDLERS
# ══════════════════════════════════════════════════════════════════════════════

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler /start"""
    user = update.effective_user
    if user is None:
        return

    if _is_admin(user.id):
        log_admin(user, "Menjalankan perintah /start")
        await _clear_admin_state(user.id, context)
    else:
        log_customer(user, "Membuka bot (/start)")

    # Simpan/perbarui user di database
    await db.upsert_user_async(
        telegram_id=user.id,
        username=user.username,
        full_name=user.full_name,
    )


    await _clear_reply_keyboard(context.bot, update.effective_chat.id, context)
    keyboard = _build_main_menu_keyboard(user.id)
    text = _build_main_menu_text(user)

    # Kirim pesan /start dengan gambar menu.png + Efek Partikel Api
    if not await _send_menu_photo(
        update.message,
        text=text,
        reply_markup=keyboard,
        chat_id=update.effective_chat.id,
        effect_id=EFFECT_FIRE,
    ):
        await _send_with_effect(
            update.message,
            text=text,
            reply_markup=keyboard,
            effect_id=EFFECT_FIRE,
        )


async def cmd_products(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler /products - tampilkan daftar produk"""
    user = update.effective_user
    if user:
        if _is_admin(user.id):
            await _clear_admin_state(user.id, context)
        log_customer(user, "Melihat daftar produk (/products)")
    await _show_product_list(update, context, edit=False)


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler /status <order_ref> - cek status pesanan tertentu"""
    user = update.effective_user
    if not context.args:
        await update.message.reply_text(
            "❓ Gunakan format: <code>/status ORD-20260825-XXXX</code>",
            parse_mode=ParseMode.HTML,
        )
        return

    order_ref = context.args[0].upper()
    if user:
        log_customer(user, f"Mengecek status pesanan: /status {order_ref}")
    await _show_order_detail(update, context, order_ref=order_ref, edit=False)


async def cmd_admin(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler /admin - Menu khusus Owner / Admin untuk kelola stok"""
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        if user:
            log_customer(user, "Mencoba mengakses /admin (Ditolak: Bukan Owner)")
        await update.message.reply_text("⛔ Anda bukan owner/admin bot ini.")
        return
    log_admin(user, "Membuka Panel Owner (/admin)")
    await _clear_admin_state(user.id, context)
    await _show_admin_stock_list(update, context, edit=False)


async def _resend_order_invoice_for_admin(order_ref: str, *, force: bool = False) -> tuple[bool, str]:
    """Kirim atau kirim ulang invoice channel untuk order tertentu (khusus admin)."""
    order = await db.get_order_by_ref_async(order_ref)
    if order is None:
        return False, f"❌ Order <code>{html.escape(order_ref)}</code> tidak ditemukan."

    status = str(order["status"] or "").upper()
    if status not in ("PAID", "COMPLETED"):
        return (
            False,
            f"⚠️ Order <code>{html.escape(order_ref)}</code> masih berstatus <b>{html.escape(status)}</b> (belum lunas).",
        )

    existing_msg_id = (
        order["channel_invoice_msg_id"]
        if "channel_invoice_msg_id" in order.keys()
        else None
    )
    if existing_msg_id and not force:
        return (
            False,
            (
                f"ℹ️ Invoice untuk <code>{html.escape(order_ref)}</code> sudah tercatat terkirim "
                f"(msg_id: <code>{existing_msg_id}</code>).\n"
                f"Gunakan <code>/invoice {html.escape(order_ref)} force</code> jika ingin kirim ulang."
            ),
        )

    channel = _normalize_channel_id(getattr(config, "FORCE_SUB_CHANNEL", "@nelstores"))
    if not channel:
        return False, "⚠️ <code>FORCE_SUB_CHANNEL</code> di file <code>.env</code> kosong."

    ok, err = await _send_channel_invoice(order_ref, order, notify_admin_on_error=False)
    if ok:
        return (
            True,
            f"✅ Invoice order <code>{html.escape(order_ref)}</code> berhasil diposting ke <code>{html.escape(channel)}</code>!",
        )
    return (
        False,
        (
            f"❌ Gagal mengirim invoice <code>{html.escape(order_ref)}</code> ke "
            f"<code>{html.escape(channel)}</code>:\n<code>{html.escape(err[:300])}</code>"
        ),
    )


async def cmd_invoice(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler /invoice [ORDER_REF] [force] - Kirim ulang invoice order lunas ke channel (Owner only)."""
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        if user:
            log_customer(user, "Mencoba mengakses /invoice (Ditolak: Bukan Owner)")
        await update.message.reply_text("⛔ Anda bukan owner/admin bot ini.")
        return

    await _clear_admin_state(user.id, context)
    args = getattr(context, "args", None) or []

    if args:
        order_ref = str(args[0]).strip().upper()
        force = len(args) > 1 and str(args[1]).strip().lower() in ("force", "-f", "--force")
        log_admin(user, f"Memicu /invoice {order_ref}" + (" (force)" if force else ""))
        _ok, feedback = await _resend_order_invoice_for_admin(order_ref, force=force)
        await update.message.reply_text(feedback, parse_mode=ParseMode.HTML)
        return

    recent = await db.get_recent_paid_orders_async(limit=8)
    if not recent:
        await update.message.reply_text(
            "📭 Belum ada order berstatus PAID/COMPLETED.",
            parse_mode=ParseMode.HTML,
        )
        return

    lines = [
        "🧾 <b>Kirim / Kirim Ulang Invoice Channel</b>\n",
        "Pilih order di bawah untuk langsung posting ke channel, atau ketik:\n"
        "<code>/invoice &lt;ORDER_REF&gt;</code>\n",
    ]
    buttons: list[list[InlineKeyboardButton]] = []
    for row in recent:
        ref = row["order_ref"]
        amount = row["final_amount"] or row["base_amount"] or 0
        prod_name = html.escape(str(row["product_name"] or "Produk")[:36])
        sent_id = row["channel_invoice_msg_id"] if "channel_invoice_msg_id" in row.keys() else None
        badge = "✅" if sent_id else "⏳"
        lines.append(f"{badge} <code>{html.escape(ref)}</code> — {prod_name} ({_fmt_rupiah(amount)})")
        btn_prefix = "🔁 Repost" if sent_id else "🧾 Kirim"
        cb = f"admin_inv:{ref}:force" if sent_id else f"admin_inv:{ref}"
        buttons.append([InlineKeyboardButton(f"{btn_prefix} {ref}", callback_data=cb)])

    await update.message.reply_text(
        "\n".join(lines),
        reply_markup=InlineKeyboardMarkup(buttons),
        parse_mode=ParseMode.HTML,
    )


async def _send_broadcast_preview(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    user: Any,
    text: str,
    *,
    retry_prompt: bool = False,
) -> None:
    """Validasi panjang & HTML teks broadcast, lalu tampilkan pratinjau konfirmasi."""
    cancel_kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")],
    ])
    if len(text) > 4096:
        await update.message.reply_text(
            f"❌ <b>Pesan broadcast terlalu panjang!</b>\n\n"
            f"Panjang teks Anda: <b>{len(text)} karakter</b> (batas maksimal Telegram: <b>4096 karakter</b>).\n"
            f"Silakan persingkat teks lalu kirimkan kembali:",
            reply_markup=cancel_kb,
            parse_mode=ParseMode.HTML,
        )
        return

    user_count = await db.get_active_user_count_async()
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("🚀 Ya, Kirim Broadcast", callback_data="admin_bcast:send")],
        [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")],
    ])
    preview_text = (
        f"📢 <b>Pratinjau Pesan Broadcast</b>\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"{text}\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"👥 Target Penerima: <b>{user_count} Pengguna Aktif</b>\n\n"
        f"Apakah Anda yakin ingin mengirim pesan broadcast ini sekarang?"
    )
    try:
        if len(preview_text) <= 4096:
            await update.message.reply_text(
                preview_text,
                reply_markup=keyboard,
                parse_mode=ParseMode.HTML,
            )
        else:
            # Teks valid (<= 4096) namun melebihi batas bila digabung header pratinjau:
            # kirim isi pesan dulu untuk validasi HTML penuh, lalu kirim tombol konfirmasi.
            await update.message.reply_text(
                text,
                parse_mode=ParseMode.HTML,
            )
            await update.message.reply_text(
                f"📢 <b>Konfirmasi Pengiriman Broadcast</b>\n\n"
                f"👥 Target Penerima: <b>{user_count} Pengguna Aktif</b>\n\n"
                f"Apakah Anda yakin ingin mengirim pesan di atas sekarang?",
                reply_markup=keyboard,
                parse_mode=ParseMode.HTML,
            )
        context.user_data["broadcast_text"] = text
        context.user_data["admin_state"] = "BROADCAST_CONFIRM"
        await db.set_admin_state_async(user.id, "BROADCAST_CONFIRM", {"broadcast_text": text})
    except Exception as e:
        suffix = "\nSilakan kirimkan kembali teks broadcast:" if retry_prompt else ""
        await update.message.reply_text(
            f"❌ <b>Format HTML pesan tidak valid!</b>\n\n"
            f"Detail error: <code>{html.escape(str(e))}</code>\n\n"
            f"Pastikan semua tag (seperti <code>&lt;b&gt;</code>, <code>&lt;i&gt;</code>, <code>&lt;code&gt;</code>) ditutup dengan benar.{suffix}",
            reply_markup=cancel_kb if retry_prompt else None,
            parse_mode=ParseMode.HTML,
        )


async def cmd_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler /broadcast <pesan> - Kirim pesan broadcast ke semua pengguna (Owner only)"""
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        await update.message.reply_text("⛔ Anda bukan owner/admin bot ini.")
        return

    log_admin(user, "Memicu perintah /broadcast")
    if context.args:
        text = " ".join(context.args)
        await _send_broadcast_preview(update, context, user, text, retry_prompt=False)
    else:
        await _handle_admin_broadcast_start(update, context)


# ══════════════════════════════════════════════════════════════════════════════
# CALLBACK QUERY HANDLERS
# ══════════════════════════════════════════════════════════════════════════════

async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Router untuk semua callback query dari InlineKeyboard."""
    query = update.callback_query
    user = update.effective_user

    data: str = query.data or ""
    parts = data.split(":")
    action = parts[0]

    # ── Security Check: Anti-Flood Rate Limiting ──
    if user and not _check_rate_limit(user.id):
        try:
            await query.answer("⏳ Terlalu cepat! Mohon tunggu sebentar...", show_alert=False)
        except Exception:
            pass
        return

    # ── Security Check: Akses Khusus Admin / Owner ──
    if action.startswith("admin"):
        if user is None or not _is_admin(user.id):
            if user:
                log_customer(user, f"Percobaan akses tidak sah ke admin callback: {data}")
            try:
                await query.answer("⛔ Akses ditolak! Khusus Owner/Admin.", show_alert=True)
            except Exception:
                pass
            return

    # Khusus verifikasi keanggotaan channel jika tombol lama ditekan
    if action == "check_sub":
        await _handle_check_sub(update, context)
        return

    if action != "buy_custom":
        context.user_data.pop("user_state", None)

    if user and _is_admin(user.id) and action in (
        "menu", "product", "buy", "buy_qty", "buy_custom",
        "buy_confirm", "order", "cancel_order", "back", "admin_promo",
    ):
        await _clear_admin_state(user.id, context)

    match action:
        case "menu":
            force_new = ("new" in parts)
            await _handle_menu(update, context, parts[1] if len(parts) > 1 else "", force_new=force_new)
        case "product":
            await _handle_product(update, context, parts[1] if len(parts) > 1 else "")
        case "buy":
            await _handle_buy(update, context, parts[1] if len(parts) > 1 else "")
        case "buy_qty":
            if len(parts) >= 3 and parts[1].isdigit() and parts[2].isdigit():
                await _show_order_confirmation(update, context, product_id=int(parts[1]), qty=int(parts[2]))
        case "buy_custom":
            if len(parts) >= 2 and parts[1].isdigit():
                await _handle_buy_custom_start(update, context, product_id=int(parts[1]))
        case "buy_confirm":
            if len(parts) >= 3 and parts[1].isdigit() and parts[2].isdigit():
                await _process_purchase(update, context, product_id=int(parts[1]), qty=int(parts[2]))
            elif len(parts) == 2 and parts[1].isdigit():
                await _process_purchase(update, context, product_id=int(parts[1]), qty=1)
        case "order":
            await _handle_order_detail_cb(update, context, parts[1] if len(parts) > 1 else "")
        case "cancel_order":
            ref = parts[1] if len(parts) > 1 else ""
            await _handle_cancel_order(update, context, ref)
        case "back":
            await _handle_back(update, context, parts[1] if len(parts) > 1 else "")
        case "admin":
            await _clear_admin_state(user.id if user else None, context)
            await _show_admin_stock_list(update, context, edit=True)
        case "admin_prod":
            await _clear_admin_state(user.id if user else None, context)
            if len(parts) > 1 and parts[1].isdigit():
                await _show_admin_product_detail(update, context, int(parts[1]))
        case "admin_stock":
            if len(parts) >= 4:
                # format: admin_stock:<action>:<val>:<product_id>
                await _handle_admin_stock_action(
                    update, context, action=parts[1], val_str=parts[2], prod_id_str=parts[3]
                )
        case "admin_add":
            sub_action = parts[1] if len(parts) > 1 else ""
            if sub_action == "start":
                await _handle_admin_add_start(update, context)
            elif sub_action == "skip_desc":
                await _handle_admin_add_skip_desc(update, context)
            elif sub_action == "unlim_stock":
                await _handle_admin_add_unlim_stock(update, context)
        case "admin_bcast":
            sub_action = parts[1] if len(parts) > 1 else ""
            if sub_action == "start":
                await _handle_admin_broadcast_start(update, context)
            elif sub_action == "send":
                await _handle_admin_broadcast_send(update, context)
        case "admin_edit":
            if len(parts) >= 3 and parts[2].isdigit():
                await _handle_admin_edit_start(update, context, field=parts[1], product_id=int(parts[2]))
        case "admin_stk":
            await _clear_admin_state(user.id if user else None, context)
            sub_action = parts[1] if len(parts) > 1 else ""
            target_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            if sub_action == "add":
                await _handle_admin_stock_item_add_start(update, context, product_id=target_id)
            elif sub_action == "list":
                await _show_admin_stock_items_list(update, context, product_id=target_id)
            elif sub_action == "view":
                await _show_admin_stock_item_detail(update, context, stock_id=target_id)
            elif sub_action == "edit":
                await _handle_admin_stock_item_edit_start(update, context, stock_id=target_id)
            elif sub_action == "del":
                await _handle_admin_stock_item_delete(update, context, stock_id=target_id)
        case "admin_cancel":
            await _clear_admin_state(user.id if user else None, context)
            await query.answer("↩️ Dibatalkan")
            sub_target = parts[1] if len(parts) > 1 else ""
            target_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            if sub_target == "stk_view":
                await _show_admin_stock_item_detail(update, context, stock_id=target_id)
            elif sub_target == "stk_list":
                await _show_admin_stock_items_list(update, context, product_id=target_id)
            elif sub_target == "prod":
                await _show_admin_product_detail(update, context, product_id=target_id)
            else:
                await _show_admin_stock_list(update, context, edit=True)
        case "admin_del":
            await _clear_admin_state(user.id if user else None, context)
            if len(parts) >= 3 and parts[2].isdigit():
                sub_action = parts[1]
                pid = int(parts[2])
                if sub_action == "ask":
                    await _handle_admin_delete_ask(update, context, pid)
                elif sub_action == "do":
                    await _handle_admin_delete_do(update, context, pid)
        case "admin_promo":
            sub_action = parts[1] if len(parts) > 1 else ""
            if sub_action == "preview":
                await _show_admin_promo_preview(update, context)
            elif sub_action == "send":
                await _handle_admin_promo_send(update, context)
        case "admin_inv":
            order_ref = parts[1].strip().upper() if len(parts) > 1 else ""
            force = len(parts) > 2 and parts[2].strip().lower() == "force"
            if not order_ref:
                await query.answer("❌ Order Ref tidak valid.", show_alert=True)
            else:
                await query.answer("⏳ Mengirim invoice ke channel...")
                _ok, feedback = await _resend_order_invoice_for_admin(order_ref, force=force)
                if query.message:
                    await query.message.reply_text(feedback, parse_mode=ParseMode.HTML)
        case _:
            await _safe_edit_or_send_text(update, context, text="❓ Aksi tidak dikenali.")

    # Fallback: jawab callback query jika belum dijawab oleh handler
    try:
        await query.answer()
    except Exception:
        pass


async def _handle_check_sub(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler tombol verifikasi channel jika ada tombol lama tersisa."""
    query = update.callback_query
    if not query:
        return
    await query.answer("✅ Selamat datang!", show_alert=False)
    await _show_main_menu(update, context, force_new=False)


# ── Sub-handler menu ──────────────────────────────────────────────────────────

async def _handle_menu(update: Update, context: ContextTypes.DEFAULT_TYPE, sub: str, force_new: bool = False) -> None:
    match sub:
        case "products":
            await _show_product_list(update, context, edit=(not force_new), force_new=force_new)
        case "help":
            await _show_help(update, context)
        case "main":
            await _show_main_menu(update, context, force_new=force_new)


async def _handle_product(update: Update, context: ContextTypes.DEFAULT_TYPE, product_id_str: str) -> None:
    try:
        product_id = int(product_id_str)
    except ValueError:
        return
    await _show_product_detail(update, context, product_id=product_id)


async def _handle_buy(update: Update, context: ContextTypes.DEFAULT_TYPE, product_id_str: str) -> None:
    try:
        product_id = int(product_id_str)
    except ValueError:
        return

    product = await db.get_product_async(product_id)
    if product is None:
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    if product["stock"] == 0:
        await _safe_edit_or_send_text(update, context, text="😔 Maaf, stok produk ini habis.")
        return

    # Jika stok hanya 1 unit, tampilkan konfirmasi harga
    if product["stock"] == 1:
        await _show_order_confirmation(update, context, product_id=product_id, qty=1)
    else:
        # Jika stok > 1 atau unlimited (-1), tampilkan pemilih jumlah (Quantity Selector)
        await _show_quantity_selector(update, context, product_id=product_id)


async def _show_quantity_selector(
    update: Update, context: ContextTypes.DEFAULT_TYPE, product_id: int
) -> None:
    """Tampilan pemilihan jumlah unit (bulk order) saat stok > 1 atau unlimited."""
    product = await db.get_product_async(product_id)
    if not product:
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    stock = product["stock"]
    if stock == -1:
        stock_badge = "♾️ Unlimited"
        options = [1, 2, 3, 5, 10]
    else:
        stock_badge = f"{stock}"
        if stock <= 5:
            options = list(range(1, stock + 1))
        else:
            options = [1, 2, 3, 5]
            if stock not in options:
                options.append(stock)

    p_name_esc = html.escape(product["name"])
    text = (
        f"🔢 <b>Pilih Jumlah Pembelian</b>\n\n"
        f"<blockquote>"
        f"📦 <b>Produk:</b> {p_name_esc}\n"
        f"💰 <b>Harga:</b> <code>{_fmt_rupiah(product['price'])}</code> / unit\n"
        f"📊 <b>Stok:</b> {stock_badge}"
        f"</blockquote>\n\n"
        f"👇 <i>Pilih jumlah unit yang ingin dibeli:</i>"
    )

    buttons = []
    row = []
    for q in options:
        label = f"{q}" if q != stock or stock <= 5 else f"Max ({q})"
        row.append(InlineKeyboardButton(label, callback_data=f"buy_qty:{product_id}:{q}"))
        if len(row) == 4:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)

    # Tombol ketik jumlah manual jika stok banyak atau unlimited
    if stock == -1 or stock > 3:
        buttons.append([InlineKeyboardButton("✏️ Ketik Jumlah Manual", callback_data=f"buy_custom:{product_id}")])

    buttons.append([
        InlineKeyboardButton("⬅️ Kembali", callback_data=f"product:{product_id}"),
        InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main"),
    ])

    await _safe_edit_or_send_text(update, context, text=text, reply_markup=InlineKeyboardMarkup(buttons))


async def _show_order_confirmation(
    update: Update, context: ContextTypes.DEFAULT_TYPE, product_id: int, qty: int
) -> None:
    """Tampilan konfirmasi total harga dan jumlah sebelum membuat invoice QRIS."""
    product = await db.get_product_async(product_id)
    if not product:
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    total_price = product["price"] * qty
    p_name_esc = html.escape(product["name"])

    text = (
        f"🧾 <b>Konfirmasi Rincian Pesanan</b>\n\n"
        f"<blockquote>"
        f"📦 <b>Produk:</b> {p_name_esc}\n"
        f"🔢 <b>Jumlah:</b> <b>{qty} unit</b>\n"
        f"💰 <b>Harga Satuan:</b> {_fmt_rupiah(product['price'])}\n"
        f"💵 <b>Total Bayar:</b> <b><code>{_fmt_rupiah(total_price)}</code></b>"
        f"</blockquote>\n\n"
        f"<i>Klik tombol di bawah untuk membuat tagihan QRIS otomatis.</i>"
    )

    buttons = [
        [InlineKeyboardButton(f"💳 Lanjut Pembayaran – {_fmt_rupiah(total_price)}", callback_data=f"buy_confirm:{product_id}:{qty}")],
        [
            InlineKeyboardButton("🔢 Ganti Jumlah", callback_data=f"buy:{product_id}"),
            InlineKeyboardButton("❌ Batal", callback_data="menu:products"),
        ],
    ]

    await _safe_edit_or_send_text(update, context, text=text, reply_markup=InlineKeyboardMarkup(buttons))


async def _handle_buy_custom_start(
    update: Update, context: ContextTypes.DEFAULT_TYPE, product_id: int
) -> None:
    """Minta pembeli mengetikkan jumlah unit yang diinginkan."""
    product = await db.get_product_async(product_id)
    if not product:
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    context.user_data["user_state"] = f"BUY_QTY_{product_id}"

    stock_badge = "♾️ Unlimited" if product["stock"] == -1 else f"{product['stock']} unit"
    p_name_esc = html.escape(product["name"])
    text = (
        f"✏️ <b>Masukkan Jumlah Pembelian</b>\n\n"
        f"<blockquote>"
        f"📦 <b>Produk:</b> {p_name_esc}\n"
        f"📊 <b>Stok Tersedia:</b> {stock_badge}"
        f"</blockquote>\n\n"
        f"Ketik dan kirimkan angka jumlah yang ingin dibeli (contoh: <code>2</code>):"
    )

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Batal", callback_data=f"buy:{product_id}")]
    ])

    await _safe_edit_or_send_text(update, context, text=text, reply_markup=keyboard)


async def _handle_order_detail_cb(update: Update, context: ContextTypes.DEFAULT_TYPE, ref: str) -> None:
    await _show_order_detail(update, context, order_ref=ref, edit=True)


async def _handle_cancel_order(
    update: Update, context: ContextTypes.DEFAULT_TYPE, order_ref: str
) -> None:
    """Batalkan order PENDING."""
    query = update.callback_query
    user = update.effective_user
    if not query or not user:
        return

    order = await db.get_order_by_ref_async(order_ref)
    if not order:
        await query.answer("❌ Pesanan tidak ditemukan.", show_alert=True)
        return

    # Cek apakah order sudah dibayar
    if order["status"] in ("PAID", "COMPLETED"):
        await query.answer("⚠️ Pesanan sudah dibayar, tidak dapat dibatalkan.", show_alert=True)
        return

    if order["status"] == "CANCELLED":
        await query.answer("Pesanan ini sudah dibatalkan.")
        return

    # Update status order menjadi CANCELLED & lepaskan stok yang di-reservasi
    await db.update_order_status_async(order_ref, "CANCELLED")
    await db.release_order_stock_async(order_ref)

    text = (
        f"❌ <b>Pesanan Dibatalkan</b>\n\n"
        f"<blockquote>"
        f"🆔 Ref Pesanan: <code>{order_ref}</code>\n"
        f"🔒 Tagihan pembayaran ditutup &amp; stok telah dikembalikan."
        f"</blockquote>"
    )
    buttons = [
        [InlineKeyboardButton("🛍️ Produk", callback_data="menu:products")],
        [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
    ]

    await query.answer("❌ Pesanan berhasil dibatalkan!")

    # Jika pesan sebelumnya adalah foto QRIS, hapus foto dan kirim pesan konfirmasi pembatalan
    if query.message and query.message.photo:
        try:
            await query.message.delete()
        except Exception:
            pass
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text=text,
            reply_markup=InlineKeyboardMarkup(buttons),
            parse_mode=ParseMode.HTML,
        )
    else:
        await _safe_edit_or_send_text(
            update, context, text=text, reply_markup=InlineKeyboardMarkup(buttons)
        )


async def _handle_back(update: Update, context: ContextTypes.DEFAULT_TYPE, dest: str) -> None:
    match dest:
        case "products":
            await _show_product_list(update, context, edit=True)
        case "main":
            await _show_main_menu(update, context)


# ══════════════════════════════════════════════════════════════════════════════
# UI BUILDERS
# ══════════════════════════════════════════════════════════════════════════════

async def _show_main_menu(update: Update, context: ContextTypes.DEFAULT_TYPE, force_new: bool = False) -> None:
    user = update.effective_user
    keyboard = _build_main_menu_keyboard(user.id if user else 0)
    text = _build_main_menu_text(user)
    has_menu_image = os.path.exists(MENU_IMAGE_PATH)
    await _clear_reply_keyboard(context.bot, update.effective_chat.id, context)
    query = update.callback_query
    if query and query.message:
        is_protected = _is_protected_message(query.message) or bool(query.data and ":new" in query.data)
        if not force_new and not is_protected:
            if query.message.photo:
                try:
                    await query.edit_message_caption(caption=text, reply_markup=keyboard, parse_mode=ParseMode.HTML)
                    return
                except Exception as err:
                    if "Message is not modified" in str(err):
                        return
            elif not has_menu_image:
                try:
                    await query.edit_message_text(text=text, reply_markup=keyboard, parse_mode=ParseMode.HTML)
                    return
                except Exception as err:
                    if "Message is not modified" in str(err):
                        return
            else:
                # Pesan sebelumnya hanya teks (misal setelah batal order): hapus agar diganti menu bergambar
                try:
                    await query.message.delete()
                except Exception:
                    pass

    # Kirim menu utama beserta gambar menu.png jika tersedia (pakai file_id cache)
    if not await _send_menu_photo(
        context.bot,
        text=text,
        reply_markup=keyboard,
        chat_id=update.effective_chat.id,
    ):
        await _safe_edit_or_send_text(update, context, text=text, reply_markup=keyboard, force_new=True)


# ══════════════════════════════════════════════════════════════════════════════
# ── Promo / Katalog Produk (Admin Only) ──────────────────────────────────────
# ══════════════════════════════════════════════════════════════════════════════

async def _build_promo_text() -> str:
    """Generate teks promo katalog produk untuk di-forward/share admin."""
    products = await db.get_all_products_async()

    lines = [
        "<b>SONEL STORE</b>",
        "",
    ]

    if not products:
        lines.append("<i>Belum ada produk tersedia saat ini.</i>")
    else:
        for idx, p in enumerate(products, 1):
            if p["stock"] == -1:
                stok_label = "♾️ Unlimited"
            elif p["stock"] == 0:
                stok_label = "❌ Kosong"
            else:
                stok_label = f"{p['stock']} unit"

            p_name_esc = html.escape(p["name"])
            lines.append(f"{idx}. <b>{p_name_esc}</b>")
            lines.append(f"   💰 {_fmt_rupiah(p['price'])} | 📦 {stok_label}")
            lines.append("")

    lines += [
        "🛍️Order @Sonelzbot",
        "❓ @GwSonel",
        "⭐ @nelstores",
    ]
    return "\n".join(lines)



async def _handle_admin_promo_send(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    """Kirim pesan promo katalog sebagai pesan baru (bisa di-forward oleh admin)."""
    user = update.effective_user
    query = update.callback_query
    if user is None or not _is_admin(user.id):
        return

    promo_text = await _build_promo_text()

    await query.answer("✅ Pesan promo dikirim!", show_alert=False)

    # Kirim sebagai pesan baru terpisah agar mudah di-forward
    await context.bot.send_message(
        chat_id=update.effective_chat.id,
        text=promo_text,
        parse_mode=ParseMode.HTML,
    )

    log_admin(user, "Mengirim pesan promo katalog produk")

    # Kirim notifikasi singkat dengan tombol kembali
    notif = (
        "✅ <b>Pesan promo berhasil dibuat!</b>\n\n"
        "<i>Salin atau forward pesan di atas ke grup/channel promosi Anda.</i>"
    )
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("⬅️ Kembali ke Panel", callback_data="admin:stock")],
    ])
    await context.bot.send_message(
        chat_id=update.effective_chat.id,
        text=notif,
        reply_markup=keyboard,
        parse_mode=ParseMode.HTML,
    )


async def cmd_promo(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler /promo - Generate pesan promo katalog (Owner only)"""
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        if user:
            log_customer(user, "Mencoba mengakses /promo (Ditolak: Bukan Owner)")
        await update.message.reply_text("⛔ Perintah ini hanya untuk admin/owner.")
        return
    log_admin(user, "Menjalankan /promo — generate pesan promo katalog")
    await _clear_admin_state(user.id, context)
    await _show_admin_promo_preview(update, context, edit=False)


async def _show_admin_promo_preview(
    update: Update, context: ContextTypes.DEFAULT_TYPE, edit: bool = True
) -> None:
    """Tampilkan pratinjau pesan promo katalog ke admin sebelum dikirim."""
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    promo_text = await _build_promo_text()

    header = (
        "📣 <b>Pratinjau Pesan Promo Katalog</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━\n"
        "<i>Pesan di bawah ini yang akan dikirim:</i>\n\n"
    )

    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🚀 Kirim Pesan Promo Ini", callback_data="admin_promo:send"),
        ],
        [
            InlineKeyboardButton("⬅️ Kembali ke Panel", callback_data="admin:stock"),
        ],
    ])

    if edit:
        await _safe_edit_or_send_text(
            update, context,
            text=header + promo_text,
            reply_markup=keyboard,
        )
    else:
        await update.message.reply_text(
            text=header + promo_text,
            reply_markup=keyboard,
            parse_mode=ParseMode.HTML,
        )


# ── Owner / Admin UI ──────────────────────────────────────────────────────────

async def _show_admin_stock_list(
    update: Update, context: ContextTypes.DEFAULT_TYPE, edit: bool = False
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    products = await db.get_all_products_async()
    user_count = await db.get_user_count_async()

    text = (
        "👑 <b>Panel Owner – Kelola Produk & Stok</b>\n\n"
        f"👥 Total Pengguna Bot: <b>{user_count} User</b>\n\n"
        "Pilih produk untuk mengedit nama/harga/stok atau gunakan menu di bawah:\n\n"
    )

    buttons = [
        [
            InlineKeyboardButton("➕ Tambah Produk", callback_data="admin_add:start"),
            InlineKeyboardButton("📢 Broadcast Pesan", callback_data="admin_bcast:start"),
        ],
        [
            InlineKeyboardButton("📣 Share Promo Produk", callback_data="admin_promo:preview"),
        ],
    ]

    if products:
        for p in products:
            if p["stock"] == -1:
                stock_badge = "♾️ Unlimited"
            elif p["stock"] == 0:
                stock_badge = "❌ Habis"
            else:
                stock_badge = f"📦 {p['stock']} unit"

            text += (
                f"• <b>{p['name']}</b>\n"
                f"  💰 {_fmt_rupiah(p['price'])} | Stok: <b>{stock_badge}</b>\n\n"
            )
            buttons.append([
                InlineKeyboardButton(
                    f"⚙️ {p['name'][:24]} ({stock_badge})",
                    callback_data=f"admin_prod:{p['id']}",
                )
            ])
    else:
        text += "<i>Belum ada produk aktif. Klik tombol di bawah untuk menambahkan.</i>\n\n"

    buttons.append([InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")])
    keyboard = InlineKeyboardMarkup(buttons)

    await _safe_edit_or_send_text(update, context, text=text, reply_markup=keyboard)


async def _build_admin_product_detail_content(product, feedback_msg: str | None = None) -> tuple[str, InlineKeyboardMarkup]:
    """Helper untuk membuat teks dan keyboard panel detail produk admin."""
    pid = product["id"]
    avail_stocks = await db.get_available_stock_items_async(pid)
    # BUG-17: Stok terjual sudah dihapus dari pool — hitung dari tabel orders
    sold_count = await db.get_sold_order_count_async(pid)

    if avail_stocks or sold_count:
        stock_badge = f"📦 {len(avail_stocks)} unit ready ({sold_count} terjual)"
    elif product["stock"] == -1:
        stock_badge = "♾️ Unlimited (-1)"
    elif product["stock"] == 0:
        stock_badge = "❌ HABIS (0)"
    else:
        stock_badge = f"{product['stock']} unit"

    text = ""
    if feedback_msg:
        text += f"{feedback_msg}\n\n"

    desc_text = product["description"] if product["description"] else "<i>(Belum ada deskripsi)</i>"

    text += (
        f"👑 <b>Kelola Produk & Stok (Owner)</b>\n\n"
        f"📦 <b>{product['name']}</b>\n"
        f"📝 Deskripsi : {desc_text}\n"
        f"💰 Harga : <b>{_fmt_rupiah(product['price'])}</b>\n"
        f"📊 Stok Ready : <b>{stock_badge}</b>\n\n"
    )

    if avail_stocks:
        text += f"📬 <b>Stok Akun Ready ({len(avail_stocks)} item):</b>\n"
        for idx, item in enumerate(avail_stocks[:4], 1):
            preview = item["content"].replace("\n", " ")[:35]
            text += f" {idx}. <code>{preview}...</code>\n"
        if len(avail_stocks) > 4:
            text += f" <i>...dan {len(avail_stocks) - 4} akun lainnya</i>\n"
        text += "\n"
    else:
        deliv_text = product["delivery_content"] if ("delivery_content" in product.keys() and product["delivery_content"]) else "<i>(Belum ada stok akun di pool)</i>"
        text += (
            f"📬 <b>Pesan Default (Jika Tanpa Pool Stok):</b>\n"
            f"<code>{deliv_text}</code>\n\n"
        )

    text += "👇 <i>Pilih aksi yang ingin dilakukan:</i>"

    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("➕ Tambah Stok Akun", callback_data=f"admin_stk:add:{pid}"),
            InlineKeyboardButton(f"📋 Kelola Tiap Stok ({len(avail_stocks)})", callback_data=f"admin_stk:list:{pid}"),
        ],
        [
            InlineKeyboardButton("✏️ Edit Nama", callback_data=f"admin_edit:name:{pid}"),
            InlineKeyboardButton("📝 Edit Deskripsi", callback_data=f"admin_edit:desc:{pid}"),
        ],
        [
            InlineKeyboardButton("💰 Edit Harga", callback_data=f"admin_edit:price:{pid}"),
            InlineKeyboardButton("📬 Edit Pesan Default", callback_data=f"admin_edit:delivery:{pid}"),
        ],
        [
            InlineKeyboardButton("❌ Hapus Produk Ini", callback_data=f"admin_del:ask:{pid}"),
        ],
        [
            InlineKeyboardButton("⬅️ Kembali ke Daftar", callback_data="admin:stock"),
            InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main"),
        ],
    ])
    return text, keyboard


# ── Handler Per-Stock Item (Akun Pool) ────────────────────────────────────────

async def _handle_admin_stock_item_add_start(
    update: Update, context: ContextTypes.DEFAULT_TYPE, product_id: int
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    product = await db.get_product_async(product_id)
    if not product:
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    context.user_data["admin_state"] = f"ADD_STOCK_ITEM_{product_id}"
    await db.set_admin_state_async(user.id, f"ADD_STOCK_ITEM_{product_id}")

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Batal", callback_data=f"admin_cancel:stk_list:{product_id}")]
    ])

    await _safe_edit_or_send_text(
        update, context,
        text=(
            f"➕ <b>Tambah Stok Akun Baru</b>\n\n"
            f"Produk: <b>{product['name']}</b>\n\n"
            f"Silakan kirimkan <b>Info Akun / Lisensi</b> yang ingin dimasukkan ke stok:\n\n"
            f"💡 <i>Tips:</i>\n"
            f"• Bisa kirim 1 akun (format bebas: Email, Password, 2FA, dll).\n"
            f"• Atau kirim beberapa akun sekaligus dengan pemisah baris <code>---</code>."
        ),
        reply_markup=keyboard,
    )


async def _show_admin_stock_items_list(
    update: Update, context: ContextTypes.DEFAULT_TYPE, product_id: int
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    product = await db.get_product_async(product_id)
    if not product:
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("📦 Panel Kelola Stok", callback_data="admin:stock")],
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
        ])
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.", reply_markup=keyboard)
        return

    items = await db.get_available_stock_items_async(product_id)

    text = (
        f"📋 <b>Daftar Stok Akun Ready: {product['name']}</b>\n\n"
        f"Stok Tersedia: <b>{len(items)} unit</b>\n\n"
    )

    buttons = [
        [InlineKeyboardButton("➕ Tambah Stok Akun Baru", callback_data=f"admin_stk:add:{product_id}")]
    ]

    if items:
        for idx, item in enumerate(items, 1):
            preview = item["content"].replace("\n", " ")[:24]
            buttons.append([
                InlineKeyboardButton(
                    f"#{idx} [Ready] {preview}...",
                    callback_data=f"admin_stk:view:{item['id']}",
                )
            ])
    else:
        text += "<i>Saat ini tidak ada stok akun yang tersedia di pool.</i>\n\n"

    buttons.append([
        InlineKeyboardButton("⚙️ Detail Produk", callback_data=f"admin_prod:{product_id}"),
        InlineKeyboardButton("📦 Panel Kelola Stok", callback_data="admin:stock"),
    ])
    buttons.append([
        InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main"),
    ])

    await _safe_edit_or_send_text(update, context, text=text, reply_markup=InlineKeyboardMarkup(buttons))


async def _show_admin_stock_item_detail(
    update: Update, context: ContextTypes.DEFAULT_TYPE, stock_id: int
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    item = await db.get_stock_item_async(stock_id)
    if not item:
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("📦 Panel Kelola Stok", callback_data="admin:stock")],
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
        ])
        await _safe_edit_or_send_text(update, context, text="❌ Stok tidak ditemukan.", reply_markup=keyboard)
        return

    status_str = "✅ Ready (Belum Terjual)" if item["is_used"] == 0 else f"🔴 Terjual (Order #{item['order_id']})"

    text = (
        f"🔍 <b>Detail Stok Akun #{item['id']}</b>\n\n"
        f"📊 Status: <b>{status_str}</b>\n"
        f"📅 Dibuat: {item['created_at'][:19]}\n\n"
        f"📬 <b>Isi Info Akun:</b>\n"
        f"<code>{item['content']}</code>"
    )

    buttons = []
    if item["is_used"] == 0:
        buttons.append([
            InlineKeyboardButton("✏️ Edit Info Akun Ini", callback_data=f"admin_stk:edit:{item['id']}"),
            InlineKeyboardButton("🗑️ Hapus Stok Ini", callback_data=f"admin_stk:del:{item['id']}"),
        ])
    buttons.append([
        InlineKeyboardButton("📋 Daftar Stok Akun", callback_data=f"admin_stk:list:{item['product_id']}"),
        InlineKeyboardButton("⚙️ Detail Produk", callback_data=f"admin_prod:{item['product_id']}"),
    ])
    buttons.append([
        InlineKeyboardButton("📦 Panel Kelola Stok", callback_data="admin:stock"),
        InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main"),
    ])

    await _safe_edit_or_send_text(update, context, text=text, reply_markup=InlineKeyboardMarkup(buttons))


async def _handle_admin_stock_item_edit_start(
    update: Update, context: ContextTypes.DEFAULT_TYPE, stock_id: int
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    item = await db.get_stock_item_async(stock_id)
    if not item:
        await _safe_edit_or_send_text(update, context, text="❌ Stok tidak ditemukan.")
        return

    context.user_data["admin_state"] = f"EDIT_STOCK_ITEM_{stock_id}"
    await db.set_admin_state_async(user.id, f"EDIT_STOCK_ITEM_{stock_id}")

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Batal", callback_data=f"admin_cancel:stk_view:{stock_id}")]
    ])

    await _safe_edit_or_send_text(
        update, context,
        text=(
            f"✏️ <b>Edit Info Akun Stok #{item['id']}</b>\n\n"
            f"Isi saat ini:\n"
            f"<code>{item['content']}</code>\n\n"
            f"Silakan ketik dan kirimkan <b>Info Akun Baru</b> yang sudah diperbaiki:"
        ),
        reply_markup=keyboard,
    )


async def _handle_admin_stock_item_delete(
    update: Update, context: ContextTypes.DEFAULT_TYPE, stock_id: int
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    item = await db.get_stock_item_async(stock_id)
    if not item:
        await update.callback_query.answer("❌ Stok tidak ditemukan.", show_alert=True)
        return

    pid = item["product_id"]
    await db.delete_stock_item_async(stock_id)
    await update.callback_query.answer("🗑️ Stok akun berhasil dihapus!")
    await _show_admin_stock_items_list(update, context, product_id=pid)


async def _show_admin_product_detail(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    product_id: int,
    feedback_msg: str | None = None,
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    product = await db.get_product_async(product_id)
    if product is None:
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    text, keyboard = await _build_admin_product_detail_content(product, feedback_msg)
    await _safe_edit_or_send_text(update, context, text=text, reply_markup=keyboard)


async def _show_admin_product_detail_msg(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    product_id: int,
    feedback_msg: str | None = None,
) -> None:
    product = await db.get_product_async(product_id)
    if product is None:
        await update.message.reply_text("❌ Produk tidak ditemukan.")
        return

    text, keyboard = await _build_admin_product_detail_content(product, feedback_msg)
    await update.message.reply_text(
        text, reply_markup=keyboard, parse_mode=ParseMode.HTML
    )


# ── Handler Broadcast Pesan (Owner) ───────────────────────────────────────────

async def _handle_admin_broadcast_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    log_admin(user, "Membuka menu Broadcast Pesan")
    context.user_data.pop("broadcast_text", None)
    context.user_data["admin_state"] = "BROADCAST_INPUT"
    await db.set_admin_state_async(user.id, "BROADCAST_INPUT", {})

    user_count = await db.get_active_user_count_async()
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")]
    ])

    text = (
        f"📢 <b>Kirim Pesan Broadcast (Owner)</b>\n\n"
        f"👥 Total Sasaran: <b>{user_count} Pengguna Aktif</b>\n\n"
        f"Silakan ketik dan kirimkan <b>Teks Pesan Broadcast</b> yang ingin dikirimkan ke semua pengguna:\n\n"
        f"💡 <i>Mendukung format HTML seperti <b>tebal</b>, <i>miring</i>, <a href='https://example.com'>link</a>, dan <code>kode</code>.</i>"
    )

    await _safe_edit_or_send_text(
        update, context, text=text, reply_markup=keyboard
    )


async def _handle_admin_broadcast_send(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    global _outbound_limiter, _broadcast_manager

    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    if _broadcast_manager is not None and _broadcast_manager.is_running:
        await _clear_admin_state(user.id, context)
        await _safe_edit_or_send_text(
            update,
            context,
            text="⏳ Broadcast sebelumnya masih berjalan. Mohon tunggu hingga selesai.",
        )
        return

    bcast_text = context.user_data.get("broadcast_text", "")
    if not bcast_text:
        state, state_data = await db.get_admin_state_async(user.id)
        if state_data:
            bcast_text = state_data.get("broadcast_text", "")

    if not bcast_text:
        await _clear_admin_state(user.id, context)
        await _safe_edit_or_send_text(update, context, text="❌ Pesan broadcast tidak ditemukan atau sudah kadaluarsa.")
        return

    await _clear_admin_state(user.id, context)

    if _outbound_limiter is None:
        _outbound_limiter = PriorityOutboundLimiter()
    if _broadcast_manager is None:
        _broadcast_manager = BroadcastManager(bot=context.bot, limiter=_outbound_limiter)
    await _outbound_limiter.start()

    total_users = await db.get_active_user_count_async()
    log_admin(user, f"Memulai broadcast ke {total_users} pengguna aktif")

    status_msg = await _safe_edit_or_send_text(
        update, context,
        text=(
            f"⏳ <b>Sedang Mengirim Broadcast...</b>\n\n"
            f"👥 Target: <b>{total_users} Pengguna Aktif</b>\n"
            f"<i>Proses berjalan di latar belakang. Laporan akan dikirim saat selesai.</i>"
        ),
    )

    status_chat_id = getattr(status_msg, "chat_id", None)
    status_message_id = getattr(status_msg, "message_id", None)
    if status_chat_id is None and update.callback_query and update.callback_query.message:
        status_chat_id = update.callback_query.message.chat_id
        status_message_id = update.callback_query.message.message_id

    try:
        await _broadcast_manager.enqueue_and_start(
            admin_id=user.id,
            text=bcast_text,
            status_chat_id=status_chat_id,
            status_message_id=status_message_id,
        )
    except BroadcastAlreadyRunningError:
        await _safe_edit_or_send_text(
            update,
            context,
            text="⏳ Broadcast sebelumnya masih berjalan. Mohon tunggu hingga selesai.",
        )


# ── Handler Tambah Produk ─────────────────────────────────────────────────────

async def _handle_admin_add_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    context.user_data["admin_state"] = "ADD_NAME"
    context.user_data["new_product"] = {}
    await db.set_admin_state_async(user.id, "ADD_NAME", {})

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")]
    ])

    await _safe_edit_or_send_text(
        update, context,
        text=(
            "➕ <b>Tambah Produk Baru (Langkah 1/4)</b>\n\n"
            "Silakan ketik dan kirimkan <b>Nama Produk</b> baru:"
        ),
        reply_markup=keyboard,
    )


async def _handle_admin_add_skip_desc(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if context.user_data.get("admin_state") != "ADD_DESC":
        return

    if not context.user_data.get("new_product"):
        context.user_data["admin_state"] = None
        await _safe_edit_or_send_text(update, context, text="❌ Sesi tambah produk sudah kadaluarsa. Silakan mulai ulang.")
        return

    context.user_data["new_product"]["desc"] = ""
    context.user_data["admin_state"] = "ADD_PRICE"
    if user:
        await db.set_admin_state_async(user.id, "ADD_PRICE", context.user_data["new_product"])

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")]
    ])

    await _safe_edit_or_send_text(
        update, context,
        text=(
            "➕ <b>Tambah Produk Baru (Langkah 3/4)</b>\n\n"
            "Silakan ketik dan kirimkan <b>Harga Produk</b> dalam rupiah (angka saja, contoh: <code>45000</code>):"
        ),
        reply_markup=keyboard,
    )


async def _handle_admin_add_unlim_stock(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if context.user_data.get("admin_state") != "ADD_STOCK":
        return

    if not context.user_data.get("new_product"):
        context.user_data["admin_state"] = None
        await _safe_edit_or_send_text(update, context, text="❌ Sesi tambah produk sudah kadaluarsa. Silakan mulai ulang.")
        return

    context.user_data["admin_state"] = "ADD_UNLIM_DELIVERY"
    if user:
        await db.set_admin_state_async(user.id, "ADD_UNLIM_DELIVERY", context.user_data["new_product"])

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")]
    ])

    await _safe_edit_or_send_text(
        update, context,
        text=(
            "♾️ <b>Pesan Pengiriman Produk Unlimited</b>\n\n"
            "Silakan ketik dan kirimkan <b>Pesan / Link / Lisensi Tetap</b> yang akan otomatis dikirimkan ke pembeli setiap kali ada pembayaran berhasil (PAID):"
        ),
        reply_markup=keyboard,
    )


# ── Handler Edit Field Produk ─────────────────────────────────────────────────

async def _handle_admin_edit_start(
    update: Update, context: ContextTypes.DEFAULT_TYPE, field: str, product_id: int
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    product = await db.get_product_async(product_id)
    if not product:
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ Batal", callback_data=f"admin_cancel:prod:{product_id}")]
    ])

    match field:
        case "name":
            context.user_data["admin_state"] = f"EDIT_NAME_{product_id}"
            await db.set_admin_state_async(user.id, f"EDIT_NAME_{product_id}")
            await _safe_edit_or_send_text(
                update, context,
                text=(
                    f"✏️ <b>Edit Nama Produk</b>\n\n"
                    f"Nama saat ini: <b>{product['name']}</b>\n\n"
                    f"Silakan ketik dan kirimkan <b>Nama Baru</b>:"
                ),
                reply_markup=keyboard,
            )
        case "desc":
            context.user_data["admin_state"] = f"EDIT_DESC_{product_id}"
            await db.set_admin_state_async(user.id, f"EDIT_DESC_{product_id}")
            await _safe_edit_or_send_text(
                update, context,
                text=(
                    f"📝 <b>Edit Deskripsi Produk</b>\n\n"
                    f"Deskripsi saat ini:\n{product['description'] or '<i>(Kosong)</i>'}\n\n"
                    f"Silakan ketik dan kirimkan <b>Deskripsi Baru</b>:"
                ),
                reply_markup=keyboard,
            )
        case "price":
            context.user_data["admin_state"] = f"EDIT_PRICE_{product_id}"
            await db.set_admin_state_async(user.id, f"EDIT_PRICE_{product_id}")
            await _safe_edit_or_send_text(
                update, context,
                text=(
                    f"💰 <b>Edit Harga Produk</b>\n\n"
                    f"Harga saat ini: <b>{_fmt_rupiah(product['price'])}</b>\n\n"
                    f"Silakan ketik dan kirimkan <b>Harga Baru</b> (angka, contoh: <code>50000</code>):"
                ),
                reply_markup=keyboard,
            )
        case "stock_num":
            context.user_data["admin_state"] = f"EDIT_STOCK_NUM_{product_id}"
            await db.set_admin_state_async(user.id, f"EDIT_STOCK_NUM_{product_id}")
            stock_badge = "♾️ Unlimited" if product["stock"] == -1 else f"{product['stock']} unit"
            await _safe_edit_or_send_text(
                update, context,
                text=(
                    f"🔢 <b>Set Angka Stok Produk</b>\n\n"
                    f"Stok saat ini: <b>{stock_badge}</b>\n\n"
                    f"Silakan ketik dan kirimkan <b>Jumlah Stok Baru</b> (angka, contoh: <code>25</code>, atau ketik <code>-1</code> untuk Unlimited):"
                ),
                reply_markup=keyboard,
            )
        case "delivery":
            context.user_data["admin_state"] = f"EDIT_DELIVERY_{product_id}"
            await db.set_admin_state_async(user.id, f"EDIT_DELIVERY_{product_id}")
            deliv_curr = product["delivery_content"] if ("delivery_content" in product.keys() and product["delivery_content"]) else "<i>(Belum diatur)</i>"
            await _safe_edit_or_send_text(
                update, context,
                text=(
                    f"📬 <b>Edit Pesan Setelah Bayar (Info Akun / Lisensi)</b>\n\n"
                    f"Produk: <b>{product['name']}</b>\n\n"
                    f"Pesan saat ini:\n{deliv_curr}\n\n"
                    f"Silakan ketik dan kirimkan <b>Pesan / Info Akun / Link</b> yang akan dikirim otomatis ke pembeli setelah pembayaran berhasil (PAID):"
                ),
                reply_markup=keyboard,
            )


# ── Handler Hapus Produk ──────────────────────────────────────────────────────

async def _handle_admin_delete_ask(
    update: Update, context: ContextTypes.DEFAULT_TYPE, product_id: int
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    product = await db.get_product_async(product_id)
    if not product:
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("🗑️ Ya, Hapus Produk", callback_data=f"admin_del:do:{product_id}")],
        [InlineKeyboardButton("❌ Batal", callback_data=f"admin_cancel:prod:{product_id}")],
    ])

    await _safe_edit_or_send_text(
        update, context,
        text=(
            f"⚠️ <b>Konfirmasi Hapus Produk</b>\n\n"
            f"Apakah Anda yakin ingin menghapus produk:\n"
            f"📦 <b>{product['name']}</b>?\n\n"
            f"<i>Produk tidak akan ditampilkan lagi kepada pembeli.</i>"
        ),
        reply_markup=keyboard,
    )


async def _handle_admin_delete_do(
    update: Update, context: ContextTypes.DEFAULT_TYPE, product_id: int
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        return

    product = await db.get_product_async(product_id)
    prod_name = product["name"] if product else "Produk"

    await db.delete_product_async(product_id)
    await update.callback_query.answer("🗑️ Produk berhasil dihapus!", show_alert=False)
    await _show_admin_stock_list(update, context, edit=True)


# ── Handler Tombol Cepat Stok ─────────────────────────────────────────────────

async def _handle_admin_stock_action(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    action: str,
    val_str: str,
    prod_id_str: str,
) -> None:
    user = update.effective_user
    if user is None or not _is_admin(user.id):
        await update.callback_query.answer("⛔ Akses ditolak", show_alert=True)
        return

    try:
        val = int(val_str)
        product_id = int(prod_id_str)
    except ValueError:
        return

    feedback = ""
    match action:
        case "add":
            new_val = await db.adjust_product_stock_async(product_id, val)
            feedback = f"✅ Ditambahkan <b>+{val}</b>. Stok sekarang: <b>{new_val}</b>"
            await update.callback_query.answer(f"Stok ditambah +{val}!")
        case "sub":
            new_val = await db.adjust_product_stock_async(product_id, -val)
            feedback = f"🔻 Dikurangi <b>-{val}</b>. Stok sekarang: <b>{new_val}</b>"
            await update.callback_query.answer(f"Stok dikurangi -{val}!")
        case "zero":
            await db.update_product_stock_async(product_id, 0)
            feedback = "🗑️ Stok berhasil <b>dikosongkan (0)</b>."
            await update.callback_query.answer("Stok dikosongkan (0)!")
        case "unlim":
            await db.update_product_stock_async(product_id, -1)
            feedback = "♾️ Stok diubah menjadi <b>Unlimited</b>."
            await update.callback_query.answer("Stok diubah ke Unlimited!")

    await _show_admin_product_detail(update, context, product_id, feedback_msg=feedback)


# ── Handler Input Teks Admin ──────────────────────────────────────────────────

async def handle_text_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler untuk input teks dari pengguna (pembeli atau owner)."""
    user = update.effective_user
    if user is None:
        return

    # Anti-flood rate limiting
    if not _check_rate_limit(user.id):
        return

    text = (update.message.text or "").strip()
    if not text:
        return



    # ── 0. Input Jumlah Pembelian oleh Pembeli (Buyer Custom QTY) ─────────────
    user_state = context.user_data.get("user_state", "")
    if user_state.startswith("BUY_QTY_"):
        pid = int(user_state.replace("BUY_QTY_", ""))
        product = await db.get_product_async(pid)
        if not product:
            await update.message.reply_text("❌ Produk tidak ditemukan.")
            return

        digits = re.sub(r"[^0-9]", "", text)
        if not digits:
            await update.message.reply_text(
                "❌ Mohon kirimkan angka jumlah yang valid. Contoh: <code>2</code>",
                parse_mode=ParseMode.HTML,
            )
            return

        qty = int(digits)
        if qty <= 0:
            await update.message.reply_text("❌ Jumlah pembelian minimal adalah 1 unit.")
            return

        if product["stock"] != -1 and qty > product["stock"]:
            await update.message.reply_text(
                f"❌ Jumlah melebihi stok yang tersedia!\nStok ready saat ini: <b>{product['stock']} unit</b>.",
                parse_mode=ParseMode.HTML,
            )
            return

        log_customer(user, f"Input custom qty: {qty} untuk produk ID {pid}")
        context.user_data.pop("user_state", None)
        await _show_order_confirmation(update, context, product_id=pid, qty=qty)
        return

    # ── 1. Cek apakah Admin sedang dalam state input teks ─────────────────────
    state = ""
    data = {}
    if _is_admin(user.id):
        state = context.user_data.get("admin_state", "")
        data = context.user_data.get("new_product", {})
        if not state:
            state, db_data = await db.get_admin_state_async(user.id)
            if db_data:
                if state == "BROADCAST_CONFIRM" and "broadcast_text" in db_data:
                    context.user_data["broadcast_text"] = db_data["broadcast_text"]
                elif not data:
                    context.user_data["new_product"] = db_data
                    data = db_data

    # ── 2. Navigasi Reply Keyboard Katalog Produk (1, 2, Refresh, Menu Utama) ─
    if text == _BTN_MAIN_MENU:
        if state and _is_admin(user.id):
            await _clear_admin_state(user.id, context)
        log_customer(user, "Kembali ke Menu Utama (Reply Keyboard)")
        await _cleanup_catalog_messages(update, context)
        await _clear_reply_keyboard(context.bot, update.effective_chat.id, context, force=True)
        await _show_main_menu(update, context, force_new=True)
        return

    if text == _BTN_CATALOG_REFRESH:
        if state and _is_admin(user.id):
            await _clear_admin_state(user.id, context)
        log_customer(user, "Refresh daftar produk (Reply Keyboard)")
        await _cleanup_catalog_messages(update, context)
        await _show_product_list(update, context, edit=False, force_new=True)
        return

    if not state or state == "BROADCAST_CONFIRM":
        if text.isdigit():
            idx = int(text)
            index_map = context.user_data.get("product_index_map") or {}
            prod_id = index_map.get(idx)
            if prod_id is None:
                all_prods = await db.get_all_products_async()
                if 1 <= idx <= len(all_prods):
                    prod_id = all_prods[idx - 1]["id"]

            if prod_id is not None:
                if state and _is_admin(user.id):
                    await _clear_admin_state(user.id, context)
                log_customer(user, f"Memilih produk nomor #{idx} (Reply Keyboard)")
                await _cleanup_catalog_messages(update, context)
                await _show_product_detail(update, context, product_id=prod_id)
                return
            elif context.user_data.get("has_reply_kb"):
                await update.message.reply_text(
                    "❌ Nomor produk tidak ditemukan. Silakan pilih angka yang tersedia di keyboard bawah."
                )
                return

    if not _is_admin(user.id):
        log_customer(user, f"Kirim teks: {text[:40]}")
        return

    if not state:
        log_admin(user, f"Kirim teks: {text[:40]}")
        return

    log_admin(user, f"Input State [{state}]: {text[:40]}")

    # 1. Tambah Produk: Nama
    if state == "ADD_NAME":
        context.user_data["new_product"] = {"name": text}
        context.user_data["admin_state"] = "ADD_DESC"
        await db.set_admin_state_async(user.id, "ADD_DESC", context.user_data["new_product"])
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("⏩ Lewati Deskripsi", callback_data="admin_add:skip_desc")],
            [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")],
        ])
        await update.message.reply_text(
            f"📦 Nama: <b>{text}</b>\n\n"
            f"➕ <b>Tambah Produk (Langkah 2/4)</b>\n"
            f"Silakan kirimkan <b>Deskripsi Produk</b> (atau klik tombol Lewati):",
            reply_markup=keyboard,
            parse_mode=ParseMode.HTML,
        )
        return

    # 2. Tambah Produk: Deskripsi
    if state == "ADD_DESC":
        context.user_data["new_product"]["desc"] = text
        context.user_data["admin_state"] = "ADD_PRICE"
        await db.set_admin_state_async(user.id, "ADD_PRICE", context.user_data["new_product"])
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")],
        ])
        await update.message.reply_text(
            f"➕ <b>Tambah Produk (Langkah 3/4)</b>\n\n"
            f"Silakan kirimkan <b>Harga Produk</b> dalam rupiah (angka saja, contoh: <code>45000</code>):",
            reply_markup=keyboard,
            parse_mode=ParseMode.HTML,
        )
        return

    # 3. Tambah Produk: Harga
    if state == "ADD_PRICE":
        digits = re.sub(r"[^0-9]", "", text)
        if not digits:
            await update.message.reply_text(
                "❌ Mohon kirimkan angka harga yang valid. Contoh: <code>45000</code>",
                parse_mode=ParseMode.HTML,
            )
            return
        price = int(digits)
        if price < 1:
            await update.message.reply_text(
                "❌ Harga produk minimal adalah <b>Rp 1</b>. Silakan kirimkan harga yang valid:",
                parse_mode=ParseMode.HTML,
            )
            return
        context.user_data["new_product"]["price"] = price
        context.user_data["admin_state"] = "ADD_STOCK"
        await db.set_admin_state_async(user.id, "ADD_STOCK", context.user_data["new_product"])
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("♾️ Set Pesan Tetap (Unlimited)", callback_data="admin_add:unlim_stock")],
            [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")],
        ])
        await update.message.reply_text(
            f"💰 Harga: <b>{_fmt_rupiah(price)}</b>\n\n"
            f"➕ <b>Tambah Produk (Langkah 4/4 – Masukkan Stok Akun)</b>\n\n"
            f"Silakan kirimkan <b>Info Akun / Lisensi</b> untuk produk ini:\n\n"
            f"💡 <i>Tips:</i>\n"
            f"• Kirim 1 akun (format bebas: Email, Password, 2FA, dll).\n"
            f"• Atau kirim beberapa akun sekaligus dengan pemisah baris <code>---</code> (stok otomatis bertambah sesuai jumlah akun).\n"
            f"• Jika produk berupa link/pesan tetap tanpa stok akun unik, klik tombol <b>♾️ Set Pesan Tetap (Unlimited)</b>.",
            reply_markup=keyboard,
            parse_mode=ParseMode.HTML,
        )
        return

    # 4. Tambah Produk: Info Akun Stok Awal
    if state == "ADD_STOCK":
        new_prod = context.user_data.get("new_product", {})
        name = new_prod.get("name", "Produk Baru")
        desc = new_prod.get("desc", "")
        price = new_prod.get("price", 0)

        # Pisahkan jika ada beberapa akun dengan ---
        if "\n---\n" in text or "\n---\r\n" in text or "\n---" in text:
            raw_items = re.split(r"\n\s*---\s*\n|\n---", text)
        else:
            raw_items = [text]

        clean_items = [it.strip() for it in raw_items if it.strip()]
        if not clean_items:
            await update.message.reply_text(
                "❌ Info akun tidak boleh kosong. Silakan kirimkan info akun atau klik Batal.",
                parse_mode=ParseMode.HTML,
            )
            return

        prod_id = await db.add_product_async(name=name, description=desc, price=price, stock=0)
        added_cnt = await db.add_stock_items_async(prod_id, clean_items)

        context.user_data.pop("admin_state", None)
        context.user_data.pop("new_product", None)
        await db.clear_admin_state_async(user.id)

        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("⚙️ Kelola Produk Ini", callback_data=f"admin_prod:{prod_id}")],
            [InlineKeyboardButton("📋 Panel Kelola Produk", callback_data="admin:stock")],
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
        ])
        await update.message.reply_text(
            f"🎉 <b>Produk & Stok Berhasil Ditambahkan!</b>\n\n"
            f"📦 Nama: <b>{name}</b>\n"
            f"📝 Deskripsi: {desc or '–'}\n"
            f"💰 Harga: <b>{_fmt_rupiah(price)}</b>\n"
            f"📊 Stok Ready: <b>{added_cnt} unit akun</b>\n\n"
            f"📬 <i>{added_cnt} info akun berhasil dimasukkan ke pool stok!</i>",
            reply_markup=keyboard,
            parse_mode=ParseMode.HTML,
        )
        return

    # 4b. Tambah Produk: Pesan Pengiriman Unlimited
    if state == "ADD_UNLIM_DELIVERY":
        new_prod = context.user_data.get("new_product", {})
        name = new_prod.get("name", "Produk Baru")
        desc = new_prod.get("desc", "")
        price = new_prod.get("price", 0)

        prod_id = await db.add_product_async(name=name, description=desc, price=price, stock=-1, delivery_content=text)
        context.user_data.pop("admin_state", None)
        context.user_data.pop("new_product", None)
        await db.clear_admin_state_async(user.id)

        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("⚙️ Kelola Produk Ini", callback_data=f"admin_prod:{prod_id}")],
            [InlineKeyboardButton("📋 Panel Kelola Produk", callback_data="admin:stock")],
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
        ])
        await update.message.reply_text(
            f"🎉 <b>Produk Unlimited Berhasil Ditambahkan!</b>\n\n"
            f"📦 Nama: <b>{name}</b>\n"
            f"📝 Deskripsi: {desc or '–'}\n"
            f"💰 Harga: <b>{_fmt_rupiah(price)}</b>\n"
            f"📊 Stok: <b>♾️ Unlimited</b>\n\n"
            f"📬 <b>Pesan Pengiriman:</b>\n<code>{text}</code>",
            reply_markup=keyboard,
            parse_mode=ParseMode.HTML,
        )
        return

    # 5. Edit Nama Produk
    if state.startswith("EDIT_NAME_"):
        pid = int(state.replace("EDIT_NAME_", ""))
        await db.update_product_name_async(pid, text)
        context.user_data.pop("admin_state", None)
        await db.clear_admin_state_async(user.id)
        await _show_admin_product_detail_msg(
            update, context, pid, feedback_msg=f"✅ Nama produk berhasil diubah menjadi: <b>{text}</b>"
        )
        return

    # 6. Edit Deskripsi Produk
    if state.startswith("EDIT_DESC_"):
        pid = int(state.replace("EDIT_DESC_", ""))
        await db.update_product_description_async(pid, text)
        context.user_data.pop("admin_state", None)
        await db.clear_admin_state_async(user.id)
        await _show_admin_product_detail_msg(
            update, context, pid, feedback_msg="✅ Deskripsi produk berhasil diperbarui!"
        )
        return

    # 7. Edit Harga Produk
    if state.startswith("EDIT_PRICE_"):
        pid = int(state.replace("EDIT_PRICE_", ""))
        digits = re.sub(r"[^0-9]", "", text)
        if not digits:
            await update.message.reply_text(
                "❌ Mohon kirimkan angka harga yang valid. Contoh: <code>50000</code>",
                parse_mode=ParseMode.HTML,
            )
            return
        price = int(digits)
        if price < 1:
            await update.message.reply_text(
                "❌ Harga produk minimal adalah <b>Rp 1</b>. Silakan kirimkan harga yang valid:",
                parse_mode=ParseMode.HTML,
            )
            return
        await db.update_product_price_async(pid, price)
        context.user_data.pop("admin_state", None)
        await db.clear_admin_state_async(user.id)
        await _show_admin_product_detail_msg(
            update, context, pid, feedback_msg=f"✅ Harga produk berhasil diubah menjadi: <b>{_fmt_rupiah(price)}</b>"
        )
        return

    # 8. Edit Stok Akun Tertentu (Pool Item)
    if state.startswith("EDIT_STOCK_ITEM_"):
        sid = int(state.replace("EDIT_STOCK_ITEM_", ""))
        await db.update_stock_item_content_async(sid, text)
        context.user_data.pop("admin_state", None)
        await db.clear_admin_state_async(user.id)
        item = await db.get_stock_item_async(sid)
        if item:
            status_str = "✅ Ready (Belum Terjual)" if item["is_used"] == 0 else f"🔴 Terjual (Order #{item['order_id']})"
            msg_text = (
                f"✅ <b>Info Akun Berhasil Diperbarui!</b>\n\n"
                f"🔍 <b>Detail Stok Akun #{item['id']}</b>\n\n"
                f"📊 Status: <b>{status_str}</b>\n"
                f"📅 Dibuat: {item['created_at'][:19]}\n\n"
                f"📬 <b>Isi Info Akun Terbaru:</b>\n"
                f"<code>{item['content']}</code>"
            )
            buttons = []
            if item["is_used"] == 0:
                buttons.append([
                    InlineKeyboardButton("✏️ Edit Info Akun Ini", callback_data=f"admin_stk:edit:{item['id']}"),
                    InlineKeyboardButton("🗑️ Hapus Stok Ini", callback_data=f"admin_stk:del:{item['id']}"),
                ])
            buttons.append([
                InlineKeyboardButton("📋 Daftar Stok Akun", callback_data=f"admin_stk:list:{item['product_id']}"),
                InlineKeyboardButton("⚙️ Detail Produk", callback_data=f"admin_prod:{item['product_id']}"),
            ])
            buttons.append([
                InlineKeyboardButton("📦 Panel Kelola Stok", callback_data="admin:stock"),
                InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main"),
            ])
            await update.message.reply_text(
                msg_text, reply_markup=InlineKeyboardMarkup(buttons), parse_mode=ParseMode.HTML
            )
        else:
            await _show_admin_stock_list(update, context, edit=False)
        return

    # 9. Set Angka Stok Produk (Manual Stock Number)
    if state.startswith("EDIT_STOCK_NUM_") or (state.startswith("EDIT_STOCK_") and not state.startswith("EDIT_STOCK_ITEM_")):
        prefix = "EDIT_STOCK_NUM_" if state.startswith("EDIT_STOCK_NUM_") else "EDIT_STOCK_"
        pid = int(state.replace(prefix, ""))
        if text.strip() == "-1":
            stock = -1
        else:
            digits = re.sub(r"[^0-9]", "", text)
            stock = int(digits) if digits else 0
        await db.update_product_stock_async(pid, stock)
        context.user_data.pop("admin_state", None)
        await db.clear_admin_state_async(user.id)
        stock_badge = "♾️ Unlimited" if stock == -1 else f"{stock} unit"
        await _show_admin_product_detail_msg(
            update, context, pid, feedback_msg=f"✅ Stok produk berhasil diubah menjadi: <b>{stock_badge}</b>"
        )
        return

    # 10. Edit Pesan Pengiriman / Info Akun Default Setelah Bayar
    if state.startswith("EDIT_DELIVERY_"):
        pid = int(state.replace("EDIT_DELIVERY_", ""))
        await db.update_product_delivery_content_async(pid, text)
        context.user_data.pop("admin_state", None)
        await db.clear_admin_state_async(user.id)
        await _show_admin_product_detail_msg(
            update, context, pid, feedback_msg="✅ Pesan default setelah bayar (info akun) berhasil disimpan!"
        )
        return

    # 11. Tambah Stok Akun ke Pool (Bisa 1 atau banyak dipisah ---)
    if state.startswith("ADD_STOCK_ITEM_"):
        pid = int(state.replace("ADD_STOCK_ITEM_", ""))
        if "\n---\n" in text or "\n---\r\n" in text or "\n---" in text:
            raw_items = re.split(r"\n\s*---\s*\n|\n---", text)
        else:
            raw_items = [text]

        raw_items = [it.strip() for it in raw_items if it.strip()]
        if not raw_items:
            await update.message.reply_text("❌ Info akun tidak boleh kosong. Silakan kirimkan info akun atau klik Batal.")
            return

        added_cnt = await db.add_stock_items_async(pid, raw_items)
        context.user_data.pop("admin_state", None)
        await db.clear_admin_state_async(user.id)
        await _show_admin_product_detail_msg(
            update, context, pid, feedback_msg=f"🎉 Berhasil menambahkan <b>+{added_cnt}</b> stok akun ke pool!"
        )
        return

    # 12. Input Pesan Broadcast ke Semua Pengguna
    if state == "BROADCAST_INPUT":
        await _send_broadcast_preview(update, context, user, text, retry_prompt=True)
        return

    # 13. Menunggu Konfirmasi Broadcast (jangan telan teks secara diam-diam)
    if state == "BROADCAST_CONFIRM":
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("🚀 Ya, Kirim Broadcast", callback_data="admin_bcast:send")],
            [InlineKeyboardButton("✏️ Ganti Teks Broadcast", callback_data="admin_bcast:start")],
            [InlineKeyboardButton("❌ Batal", callback_data="admin_cancel:stock:0")],
        ])
        await update.message.reply_text(
            "⚠️ <b>Broadcast sedang menunggu konfirmasi!</b>\n\n"
            "Silakan klik tombol <b>🚀 Ya, Kirim Broadcast</b> untuk mengirim, "
            "<b>✏️ Ganti Teks Broadcast</b> untuk menulis ulang, atau <b>❌ Batal</b> untuk membatalkan.",
            reply_markup=keyboard,
            parse_mode=ParseMode.HTML,
        )
        return


async def _cleanup_catalog_messages(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Hapus pesan input user dan pesan katalog sebelumnya agar chat tetap bersih."""
    old_cat_id = context.user_data.pop("catalog_msg_id", None)
    chat_id = update.effective_chat.id if update.effective_chat else None
    if old_cat_id and chat_id:
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=old_cat_id)
        except Exception:
            pass
    if update.message:
        try:
            await update.message.delete()
        except Exception:
            pass


async def _show_product_list(
    update: Update, context: ContextTypes.DEFAULT_TYPE, edit: bool = False, force_new: bool = False
) -> None:
    products = await db.get_all_products_async()
    chat_id = update.effective_chat.id
    query = update.callback_query

    if not products:
        await _clear_reply_keyboard(context.bot, chat_id, context)
        msg = (
            "🛍️ <b>Katalog Produk</b>\n\n"
            "<blockquote>😔 Saat ini belum ada produk yang tersedia.</blockquote>"
        )
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")]
        ])
        await _safe_edit_or_send_text(update, context, text=msg, reply_markup=keyboard, force_new=force_new)
        return

    # Hapus pesan menu/detail sebelumnya jika aman (bukan invoice/QRIS)
    if query and query.message and not force_new and not _is_protected_message(query.message):
        try:
            await query.message.delete()
        except Exception:
            pass
        context.user_data.pop("catalog_msg_id", None)
    elif not query:
        old_cat_id = context.user_data.pop("catalog_msg_id", None)
        if old_cat_id:
            try:
                await context.bot.delete_message(chat_id=chat_id, message_id=old_cat_id)
            except Exception:
                pass

    context.user_data["product_index_map"] = {i: p["id"] for i, p in enumerate(products, 1)}
    context.user_data["has_reply_kb"] = True

    item_lines = []
    for i, p in enumerate(products, 1):
        if p["stock"] == 0:
            stock_tag = "❌ Habis"
        elif p["stock"] == -1:
            stock_tag = "♾️ Unlimited"
        else:
            stock_tag = f"📦 Stok: <b>{p['stock']}</b>"
        p_name_esc = html.escape(p["name"])
        item_lines.append(
            f"<b>{i}. {p_name_esc}</b>\n"
            f"   💰 <code>{_fmt_rupiah(p['price'])}</code>  •  {stock_tag}"
        )

    text = (
        f"🛍️ <b>Katalog Produk — Sonel Store</b>\n\n"
        f"<blockquote>" + "\n\n".join(item_lines) + "</blockquote>\n\n"
        f"👇 <i>Tap angka produk di keyboard bawah untuk memilih.</i>"
    )
    if len(text) > 3900:
        compact_lines = [
            f"<b>{i}.</b> {html.escape(p['name'])} — <code>{_fmt_rupiah(p['price'])}</code>"
            for i, p in enumerate(products, 1)
        ]
        text = (
            f"🛍️ <b>Katalog Produk — Sonel Store</b>\n\n"
            f"<blockquote>" + "\n".join(compact_lines) + "</blockquote>\n\n"
            f"👇 <i>Tap angka produk di keyboard bawah untuk memilih.</i>"
        )

    reply_kb = _build_product_reply_keyboard(products)
    sent = await context.bot.send_message(
        chat_id=chat_id,
        text=text,
        reply_markup=reply_kb,
        parse_mode=ParseMode.HTML,
    )
    if sent:
        context.user_data["catalog_msg_id"] = sent.message_id


async def _show_product_detail(
    update: Update, context: ContextTypes.DEFAULT_TYPE, product_id: int
) -> None:
    product = await db.get_product_async(product_id)
    chat_id = update.effective_chat.id
    query = update.callback_query

    if product is None:
        await _clear_reply_keyboard(context.bot, chat_id, context)
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    await _clear_reply_keyboard(context.bot, chat_id, context)

    if query and query.message and not _is_protected_message(query.message):
        try:
            await query.message.delete()
        except Exception:
            pass

    if product["stock"] == -1:
        stock_text = "♾️ Unlimited"
    elif product["stock"] == 0:
        stock_text = "❌ Habis"
    else:
        stock_text = f"📦 {product['stock']} unit"

    p_name_esc = html.escape(product["name"])
    desc_esc = html.escape(product["description"]) if product["description"] else ""
    desc_block = f"\n<blockquote>{desc_esc}</blockquote>\n" if desc_esc else "\n"

    text = (
        f"📦 <b>{p_name_esc}</b>"
        f"{desc_block}"
        f"<blockquote>"
        f"💰 <b>Harga:</b> <code>{_fmt_rupiah(product['price'])}</code>\n"
        f"📊 <b>Stok:</b> {stock_text}\n"
        f"⚡ <b>Pengiriman:</b> Otomatis Instan"
        f"</blockquote>"
    )

    buttons = []
    if product["stock"] != 0:
        buttons.append([
            InlineKeyboardButton(f"🛒 Beli Sekarang – {_fmt_rupiah(product['price'])}", callback_data=f"buy:{product_id}")
        ])
    buttons.append([
        InlineKeyboardButton("⬅️ Daftar Produk", callback_data="back:products"),
        InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main"),
    ])

    await context.bot.send_message(
        chat_id=chat_id,
        text=text,
        reply_markup=InlineKeyboardMarkup(buttons),
        parse_mode=ParseMode.HTML,
    )


async def _process_purchase(
    update: Update, context: ContextTypes.DEFAULT_TYPE, product_id: int, qty: int = 1
) -> None:
    """Proses pembelian: buat order → panggil PayKita API → tampilkan gambar QRIS dinamis."""
    query = update.callback_query
    user  = update.effective_user

    # Cek produk
    product = await db.get_product_async(product_id)
    if product is None:
        await _safe_edit_or_send_text(update, context, text="❌ Produk tidak ditemukan.")
        return

    if product["stock"] == 0:
        await _safe_edit_or_send_text(update, context, text="😔 Maaf, stok produk ini habis.")
        return

    if product["stock"] != -1 and qty > product["stock"]:
        await _safe_edit_or_send_text(
            update, context,
            text=f"😔 Maaf, stok tidak mencukupi untuk membeli <b>{qty} unit</b>.\nSisa stok: <b>{product['stock']} unit</b>."
        )
        return

    # BUG-09/13: Validasi bahwa produk punya sesuatu untuk dikirim ke pembeli
    avail_items = await db.get_available_stock_items_async(product_id)
    has_delivery = bool("delivery_content" in product.keys() and product["delivery_content"] and product["delivery_content"].strip())
    if not avail_items and not has_delivery and product["stock"] != -1:
        await _safe_edit_or_send_text(
            update, context,
            text="⚠️ Stok akun produk ini sedang dalam persiapan.\nSilakan coba lagi nanti atau hubungi admin."
        )
        return

    # Pastikan user ada di database
    await db.upsert_user_async(telegram_id=user.id, username=user.username, full_name=user.full_name)
    user_db_id = await db.get_user_db_id_async(user.id)

    # BUG-18: Rate limit — maksimal 3 order PENDING per user
    MAX_PENDING = 3
    pending_count = await db.get_user_pending_order_count_async(user_db_id)
    if pending_count >= MAX_PENDING:
        await _safe_edit_or_send_text(
            update, context,
            text=(
                f"⏳ Anda masih memiliki <b>{pending_count}</b> pesanan yang belum dibayar.\n\n"
                f"Silakan selesaikan pembayaran pesanan sebelumnya terlebih dahulu."
            ),
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
            ])
        )
        return

    # Hitung total harga sesuai jumlah (qty)
    total_price = product["price"] * qty

    # Buat referensi order unik
    order_ref = _make_order_ref()

    # Simpan order ke database (status PENDING)
    order_id = await db.create_order_async(
        order_ref=order_ref,
        user_id=user_db_id,
        product_id=product_id,
        qty=qty,
        base_amount=total_price,
    )

    # 🔒 RESERVASI STOK INSTAN: Kunci `qty` unit stok agar tidak bisa dibeli user lain
    reserved = await db.reserve_stock_for_order_async(product_id=product_id, order_id=order_id, qty=qty)
    if not reserved:
        await db.update_order_status_async(order_ref, "CANCELLED")
        await _safe_edit_or_send_text(
            update, context,
            text="😔 Maaf, stok produk tidak mencukupi untuk jumlah yang diminta karena baru saja diambil pembeli lain."
        )
        return

    # Panggil PayKita API
    result = await paykita.create_order(
        base_amount=total_price,
        reference=order_ref,
    )

    if not result.success:
        await db.update_order_status_async(order_ref, "FAILED")
        await db.release_order_stock_async(order_ref)  # 🔓 Lepaskan stok kembali jika API gagal
        await _safe_edit_or_send_text(
            update,
            context,
            text=(
                f"❌ Gagal membuat pembayaran.\n\n"
                f"Error: {result.error}\n\n"
                f"Order Ref: <code>{order_ref}</code>\n"
                f"Hubungi admin jika masalah berlanjut."
            ),
        )
        return

    # Simpan data PayKita ke database
    await db.update_order_paykita_async(
        order_ref=order_ref,
        paykita_id=result.paykita_id,
        final_amount=result.final_amount,
        qris_data=result.qris_data,
        checkout_url=result.checkout_url,
        payment_info=json.dumps(result.raw, ensure_ascii=False),
    )

    amount_text = _fmt_rupiah(result.final_amount) if result.final_amount else _fmt_rupiah(total_price)
    qty_info = f" ({qty} unit)" if qty > 1 else ""
    p_name_esc = html.escape(product["name"])

    text = (
        f"🧾 <b>Tagihan Pembayaran QRIS</b>\n\n"
        f"<blockquote>"
        f"🆔 <b>Order ID:</b> <code>{order_ref}</code>\n"
        f"📦 <b>Produk:</b> {p_name_esc}{qty_info}\n"
        f"🔢 <b>Jumlah:</b> <b>{qty} unit</b>\n"
        f"💰 <b>Total Bayar:</b> <b><code>{amount_text}</code></b>"
        f"</blockquote>\n\n"
        f"📱 Scan QRIS di atas melalui BCA, DANA, GoPay, OVO, ShopeePay, atau m-Banking apa saja.\n"
        f"<i>Pembayaran akan terkonfirmasi otomatis setelah transfer selesai.</i>"
    )

    buttons = [
        [
            InlineKeyboardButton("🔄 Cek Status", callback_data=f"order:{order_ref}"),
            InlineKeyboardButton("❌ Batalkan", callback_data=f"cancel_order:{order_ref}"),
        ],
        [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
    ]

    # Kirim foto QRIS langsung ke chat (status pembayaran dipantau oleh centralized payment sweeper)
    if result.qris_data:
        try:
            if query and query.message:
                await query.message.delete()
        except Exception:
            pass
        msg = await context.bot.send_photo(
            chat_id=update.effective_chat.id,
            photo=await generate_qris_image_async(result.qris_data),
            caption=text,
            reply_markup=InlineKeyboardMarkup(buttons),
            parse_mode=ParseMode.HTML,
        )
        if msg:
            await db.update_order_telegram_msg_async(order_ref, msg.chat_id, msg.message_id)
    else:
        await _safe_edit_or_send_text(
            update,
            context,
            text=text,
            reply_markup=InlineKeyboardMarkup(buttons),
        )

    # Kirim notifikasi ke admin
    await _notify_admin_new_order(order_ref, user, product, amount_text, qty=qty)

    # Log order di terminal
    log_order(f"Order Dibuat: {order_ref} | {product['name']} (x{qty}) | {amount_text} oleh {_user_tag(user)}")


async def _send_paid_receipt_to_user(
    bot_instance: Bot | None,
    order_ref: str,
    order: Any,
    delivery_text: str,
    chat_id: int | None,
    message_id: int | None,
) -> None:
    """Hapus pesan QRIS lama, kirim struk & detail akun dengan efek celebration, lalu pin pesan."""
    if not order:
        return
    if bot_instance is None:
        bot_instance = await _get_bot()

    target_chat_id = chat_id
    if not target_chat_id:
        target_chat_id = await db.get_user_telegram_id_async(order["user_id"])
    if not target_chat_id:
        logger.warning("_send_paid_receipt_to_user: chat_id tidak ditemukan untuk order %s", order_ref)
        return

    produk_obj = await db.get_product_async(order["product_id"], include_inactive=True)
    produk_nama = produk_obj["name"] if produk_obj else "–"
    prod_nama_esc = html.escape(produk_nama)

    log_payment(
        f"✅ {order_ref} PAID / LUNAS ({_fmt_rupiah(order['final_amount'] or order['base_amount'])}) | Produk: {produk_nama}"
    )

    text = (
        f"🎉 <b>Pembayaran Berhasil!</b>\n\n"
        f"🆔 <b>Order ID:</b> <code>{order['order_ref']}</code>\n"
        f"📦 <b>Produk:</b> {prod_nama_esc}\n"
        f"💰 <b>Total:</b> {_fmt_rupiah(order['final_amount'] or order['base_amount'])}\n"
        f"📅 <b>Waktu:</b> {order['created_at'][:19]}\n\n"
        f"📬 <b>Detail Akun / Lisensi:</b>\n"
        f"{delivery_text or 'Pesanan Anda telah berhasil diproses.'}\n\n"
        f"<i>Terima kasih telah berbelanja di Sonel Store!</i>"
    )
    buttons = [
        [InlineKeyboardButton("🛍️ Beli Produk Lain", callback_data="menu:products:new")],
        [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main:new")],
    ]

    if message_id:
        try:
            await _dispatch_priority_high(
                lambda: bot_instance.delete_message(chat_id=target_chat_id, message_id=message_id)
            )
        except Exception:
            pass

    new_msg = await _dispatch_priority_high(
        lambda: _send_with_effect(
            bot_instance,
            chat_id=target_chat_id,
            text=text,
            reply_markup=InlineKeyboardMarkup(buttons),
            effect_id=EFFECT_PARTY,
        )
    )

    if new_msg:
        await db.update_order_telegram_msg_async(order_ref, new_msg.chat_id, new_msg.message_id)
        try:
            await _dispatch_priority_high(
                lambda: bot_instance.pin_chat_message(
                    chat_id=new_msg.chat_id,
                    message_id=new_msg.message_id,
                    disable_notification=False,
                )
            )
            logger.info("Order %s berhasil di-pin di chat %s", order_ref, new_msg.chat_id)
        except Exception as e:
            logger.warning("Gagal pin pesan order %s: %s", order_ref, e)


def _order_elapsed_seconds(order: Any) -> int:
    """Hitung umur order dalam detik sejak created_at (UTC)."""
    created_at = order["created_at"] if order and "created_at" in order.keys() else None
    if not created_at:
        return 0
    try:
        created_dt = datetime.fromisoformat(str(created_at))
        if created_dt.tzinfo is None:
            created_dt = created_dt.replace(tzinfo=timezone.utc)
        now_dt = datetime.now(timezone.utc)
        return max(0, int((now_dt - created_dt).total_seconds()))
    except Exception:
        return 0


_fulfillment_claimed_box: contextvars.ContextVar[list[bool] | None] = contextvars.ContextVar(
    "_fulfillment_claimed_box", default=None
)


async def _sweep_single_pending_order(
    order: Any,
    semaphore: asyncio.Semaphore,
    max_seconds: int,
) -> None:
    """Periksa satu order PENDING: expire jika kadaluarsa, atau cek PayKita jika masih aktif."""
    order_ref = order["order_ref"]
    elapsed = _order_elapsed_seconds(order)

    if elapsed >= max_seconds:
        fresh = await db.get_order_by_ref_async(order_ref)
        if fresh and fresh["status"] == "PENDING":
            await db.update_order_status_async(order_ref, "EXPIRED")
            await db.release_order_stock_async(order_ref)
        return

    paykita_id = order["paykita_id"] if "paykita_id" in order.keys() else None
    if not paykita_id:
        return

    async with semaphore:
        try:
            pk_data = await paykita.get_order_status(paykita_id)
        except Exception:
            logger.exception("Error sweep status PayKita ref=%s", order_ref)
            return

    if not pk_data:
        return

    pk_status = str(pk_data.get("status", "")).upper()
    if pk_status == "PAID":
        claimed_box = [True]
        token = _fulfillment_claimed_box.set(claimed_box)
        try:
            delivery_text = await execute_order_fulfillment(order_ref, order, send_notification=False)
        finally:
            _fulfillment_claimed_box.reset(token)

        if not claimed_box[0]:
            logger.info("Sweeper: order %s sudah diklaim proses lain, skip kirim receipt.", order_ref)
            return

        fresh_order = await db.get_order_by_ref_async(order_ref)
        bot_instance = _app.bot if _app is not None else None
        chat_id = order["chat_id"] if "chat_id" in order.keys() else None
        message_id = order["message_id"] if "message_id" in order.keys() else None
        await _send_paid_receipt_to_user(
            bot_instance,
            order_ref,
            fresh_order or order,
            delivery_text,
            chat_id,
            message_id,
        )
    elif pk_status in ("EXPIRED", "FAILED", "CANCELLED"):
        await db.update_order_status_async(order_ref, pk_status)
        await db.release_order_stock_async(order_ref)


async def _sweep_pending_orders_once() -> None:
    """Jalankan satu siklus pemeriksaan untuk seluruh order PENDING."""
    pending_orders = await db.get_pending_orders_for_sweep_async()
    if not pending_orders:
        return

    max_seconds = config.ORDER_EXPIRY_MINUTES * 60
    semaphore = asyncio.Semaphore(_SWEEPER_CONCURRENCY)
    results = await asyncio.gather(
        *(_sweep_single_pending_order(order, semaphore, max_seconds) for order in pending_orders),
        return_exceptions=True,
    )
    for order, res in zip(pending_orders, results):
        if isinstance(res, Exception):
            ref = order["order_ref"] if order and "order_ref" in order.keys() else "unknown"
            logger.error("Sweeper error pada order %s: %s", ref, res, exc_info=res)


async def _payment_sweeper_loop(stop_event: asyncio.Event | None = None) -> None:
    """Loop terpusat untuk memeriksa status pembayaran order PENDING secara berkala."""
    logger.info("Centralized payment sweeper dimulai (interval=%ds).", _SWEEPER_INTERVAL_SECONDS)
    try:
        while True:
            if stop_event is not None:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=_SWEEPER_INTERVAL_SECONDS)
                    break
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(_SWEEPER_INTERVAL_SECONDS)

            try:
                await _sweep_pending_orders_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Gagal menjalankan siklus _sweep_pending_orders_once")
    except asyncio.CancelledError:
        logger.info("Centralized payment sweeper dihentikan.")
        raise


async def _execute_order_fulfillment_with_status(
    order_ref: str, order: Any, send_notification: bool = False
) -> tuple[str, bool]:
    """
    Jalankan fulfillment order dengan atomic idempotency guard PENDING -> PROCESSING.
    Mengembalikan (delivery_text, claimed_by_us).
    """
    # Re-read fresh dari DB untuk menghindari stale data
    fresh_order = await db.get_order_by_ref_async(order_ref)
    if not fresh_order:
        return "", False

    # Jika sudah diproses (bukan PENDING), kembalikan fulfillment yang ada
    if fresh_order["status"] in ("COMPLETED", "PROCESSING", "PAID"):
        logger.info("execute_order_fulfillment: order %s sudah %s, skip.", order_ref, fresh_order["status"])
        existing = (fresh_order["fulfillment"] or "") if "fulfillment" in fresh_order.keys() else ""
        return existing, False

    # Atomic lock: PENDING → PROCESSING (hanya satu coroutine yang berhasil)
    if not await db.mark_order_processing_if_pending_async(order_ref):
        # Proses lain sudah mengklaim order ini
        fresh_order = await db.get_order_by_ref_async(order_ref)
        existing = (fresh_order["fulfillment"] or "") if (fresh_order and "fulfillment" in fresh_order.keys()) else ""
        return existing, False

    # Re-read setelah mark (untuk mendapatkan data terbaru)
    order = await db.get_order_by_ref_async(order_ref) or order

    product = await db.get_product_async(order["product_id"], include_inactive=True)
    product_name = product["name"] if product else "Produk"
    qty = order["qty"] if ("qty" in order.keys() and order["qty"]) else 1

    # Klaim akun unik dari pool stock (klaim sejumlah qty unit yang sudah di-reserve untuk order ini)
    claimed_items = await db.claim_reserved_stock_items_async(product_id=order["product_id"], order_id=order["id"], qty=qty)
    if claimed_items:
        if len(claimed_items) == 1:
            delivery = f"<code>{html.escape(claimed_items[0])}</code>"
        else:
            blocks = []
            for idx, item_content in enumerate(claimed_items, 1):
                blocks.append(f"📦 <b>[ Akun #{idx} ]</b>\n<code>{html.escape(item_content)}</code>")
            delivery = "\n\n━━━━━━━━━━━━━━━━━━━━━\n\n".join(blocks)
    elif product and "delivery_content" in product.keys() and product["delivery_content"] and product["delivery_content"].strip():
        base_deliv = product["delivery_content"].strip()
        if qty > 1:
            delivery = f"🔢 <b>Jumlah:</b> {qty} unit\n\n<code>{html.escape(base_deliv)}</code>"
        else:
            delivery = f"<code>{html.escape(base_deliv)}</code>"
    else:
        delivery = "⚠️ <i>Stok akun sedang kosong. Silakan hubungi admin toko dengan mengirimkan Order ID ini untuk klaim akun Anda.</i>"

    # BUG-02: Satu kali DB write untuk fulfillment + COMPLETED (bukan 3x update terpisah)
    await db.update_order_fulfillment_async(order_ref, delivery)

    # 📢 Kirim invoice bukti pembelian ke channel @nelstores (hanya 1x per order berkat atomic DB lock)
    try:
        _schedule_background_task(
            _send_channel_invoice(order_ref, order),
            name=f"channel-invoice-{order_ref}",
        )
    except Exception as err:
        logger.warning("Gagal memicu pengiriman invoice channel untuk ref %s: %s", order_ref, err)

    if send_notification:
        prod_name_esc = html.escape(product_name)
        msg = (
            f"🎉 <b>Pembayaran Berhasil!</b>\n\n"
            f"🆔 <b>Order ID:</b> <code>{order_ref}</code>\n"
            f"📦 <b>Produk:</b> {prod_name_esc}\n"
            f"💰 <b>Total:</b> {_fmt_rupiah(order['final_amount'] or order['base_amount'])}\n"
            f"✅ <b>Status:</b> PAID (SELESAI)\n\n"
            f"📬 <b>Detail Akun / Lisensi:</b>\n"
            f"{delivery}\n\n"
            f"<i>Terima kasih telah berbelanja di Sonel Store!</i>"
        )
        await send_payment_notification(order["user_id"], order_ref, msg)

    return delivery, True


async def execute_order_fulfillment(order_ref: str, order, send_notification: bool = False) -> str:
    """
    Proses fulfillment order yang sudah berstatus PAID/PENDING.

    BUG-01/02/11/12 — IDEMPOTENCY GUARD:
    Menggunakan atomic DB transition PENDING→PROCESSING sehingga hanya SATU
    proses (auto-check, cek-status, atau webhook) yang berhasil menjalankan
    fulfillment. Proses lain akan menemukan status bukan PENDING dan langsung
    return fulfillment yang sudah ada.
    """
    delivery, claimed = await _execute_order_fulfillment_with_status(
        order_ref, order, send_notification=send_notification
    )
    claimed_box = _fulfillment_claimed_box.get()
    if claimed_box is not None:
        claimed_box[0] = claimed
    return delivery


async def _show_order_detail(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    order_ref: str,
    edit: bool = False,
) -> None:
    order = await db.get_order_by_ref_async(order_ref)

    if order is None:
        msg = f"❌ Order <code>{order_ref}</code> tidak ditemukan."
        await _safe_edit_or_send_text(update, context, text=msg)
        return

    # Sinkronisasi status live ke PayKita API jika saat ini masih PENDING
    status_updated = False
    if order["status"] == "PENDING" and order["paykita_id"]:
        try:
            pk_data = await paykita.get_order_status(order["paykita_id"])
            if pk_data:
                pk_status = str(pk_data.get("status", "")).upper()
                if pk_status == "PAID":
                    # BUG-12: Cek dulu apakah sudah COMPLETED sebelum fulfillment
                    fresh = await db.get_order_by_ref_async(order_ref)
                    if fresh and fresh["status"] not in ("COMPLETED", "PROCESSING", "PAID"):
                        await execute_order_fulfillment(order_ref, fresh, send_notification=False)
                    order = await db.get_order_by_ref_async(order_ref)
                    status_updated = True
                elif pk_status in ("EXPIRED", "FAILED", "CANCELLED"):
                    await db.update_order_status_async(order_ref, pk_status)
                    await db.release_order_stock_async(order_ref)  # 🔓 Lepaskan stok kembali jika expired/failed/cancelled
                    order = await db.get_order_by_ref_async(order_ref)
                    status_updated = True
        except Exception:
            logger.exception("Gagal sinkronisasi status live ke PayKita ref=%s", order_ref)

    produk_obj = await db.get_product_async(order["product_id"], include_inactive=True) if order else None
    produk_nama = produk_obj["name"] if produk_obj else "–"
    prod_nama_esc = html.escape(produk_nama)

    # JIKA SUDAH PAID / COMPLETED: Tampilkan info akun & selesai
    if order["status"] in ("PAID", "COMPLETED"):
        delivery_text = order["fulfillment"]
        if not delivery_text:
            deliv_raw = produk_obj["delivery_content"] if (produk_obj and "delivery_content" in produk_obj.keys() and produk_obj["delivery_content"]) else ""
            delivery_text = f"<code>{html.escape(deliv_raw)}</code>" if deliv_raw else "Pesanan berhasil diproses."

        text = (
            f"🎉 <b>Pembayaran Berhasil!</b>\n\n"
            f"🆔 <b>Order ID:</b> <code>{order['order_ref']}</code>\n"
            f"📦 <b>Produk:</b> {prod_nama_esc}\n"
            f"💰 <b>Total:</b> {_fmt_rupiah(order['final_amount'] or order['base_amount'])}\n"
            f"📅 <b>Waktu:</b> {order['created_at'][:19]}\n\n"
            f"📬 <b>Detail Akun / Lisensi:</b>\n"
            f"{delivery_text}\n\n"
            f"<i>Terima kasih telah berbelanja di Sonel Store!</i>"
        )
        buttons = [
            [InlineKeyboardButton("🛍️ Beli Produk Lain", callback_data="menu:products:new")],
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main:new")],
        ]
    else:
        # PENDING / EXPIRED / FAILED
        emoji = _status_emoji(order["status"])
        dibayar_line = f"\n💳 <b>Dibayar:</b> {_fmt_rupiah(order['final_amount'])}" if order["final_amount"] else ""
        text = (
            f"🧾 <b>Detail Pesanan</b>\n\n"
            f"<blockquote>"
            f"🆔 <b>Order ID:</b> <code>{order['order_ref']}</code>\n"
            f"📦 <b>Produk:</b> {prod_nama_esc}\n"
            f"💰 <b>Total:</b> <code>{_fmt_rupiah(order['final_amount'] or order['base_amount'])}</code>"
            f"{dibayar_line}\n"
            f"📊 <b>Status:</b> {emoji} <b>{order['status']}</b>\n"
            f"📅 <b>Waktu:</b> {order['created_at'][:19]}"
            f"</blockquote>"
        )
        buttons = [
            [
                InlineKeyboardButton("🔄 Refresh Status", callback_data=f"order:{order_ref}"),
                InlineKeyboardButton("❌ Batalkan", callback_data=f"cancel_order:{order_ref}"),
            ],
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
        ]

    query = update.callback_query
    if edit and query and query.message:
        # Jika status baru saja terkonfirmasi PAID dari pesan foto QRIS, hapus foto dan kirim pesan teks bersih + PIN
        if status_updated and order["status"] in ("PAID", "COMPLETED") and query.message.photo:
            try:
                await query.message.delete()
            except Exception:
                pass
            new_msg = await _send_with_effect(
                query.bot,
                chat_id=query.message.chat_id,
                text=text,
                reply_markup=InlineKeyboardMarkup(buttons),
                effect_id=EFFECT_PARTY,
            )
            if new_msg:
                await db.update_order_telegram_msg_async(order_ref, new_msg.chat_id, new_msg.message_id)
                try:
                    await query.bot.pin_chat_message(
                        chat_id=query.message.chat_id,
                        message_id=new_msg.message_id,
                        disable_notification=False,
                    )
                except Exception as e:
                    logger.warning("Gagal pin pesan: %s", e)
            await query.answer("🎉 Pembayaran Anda berhasil dikonfirmasi!")
            return

        try:
            if query.message.photo:
                await query.edit_message_caption(
                    caption=text,
                    reply_markup=InlineKeyboardMarkup(buttons),
                    parse_mode=ParseMode.HTML,
                )
            else:
                await query.edit_message_text(
                    text,
                    reply_markup=InlineKeyboardMarkup(buttons),
                    parse_mode=ParseMode.HTML,
                )
            if status_updated and order["status"] in ("PAID", "COMPLETED"):
                await query.answer("🎉 Pembayaran Anda berhasil dikonfirmasi!")
                try:
                    await query.bot.pin_chat_message(
                        chat_id=query.message.chat_id,
                        message_id=query.message.message_id,
                        disable_notification=False,
                    )
                except Exception as e:
                    logger.warning("Gagal pin pesan di _show_order_detail: %s", e)
        except Exception as err:
            if "Message is not modified" in str(err):
                if order["status"] == "PENDING":
                    await query.answer("⏳ Status masih PENDING, silakan bayar terlebih dahulu.")
                else:
                    await query.answer("✅ Status pesanan sudah yang terbaru.")
            else:
                logger.warning("edit message error: %s", err)
    elif update.message:
        if order["status"] == "PENDING" and order["qris_data"]:
            await update.message.reply_photo(
                photo=await generate_qris_image_async(order["qris_data"]),
                caption=text,
                reply_markup=InlineKeyboardMarkup(buttons),
                parse_mode=ParseMode.HTML,
            )
        else:
            await update.message.reply_text(
                text,
                reply_markup=InlineKeyboardMarkup(buttons),
                parse_mode=ParseMode.HTML,
            )


async def _show_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    admin_line = "\n/admin – Panel kelola stok" if user and _is_admin(user.id) else ""
    text = (
        "ℹ️ <b>Panduan &amp; Bantuan — Sonel Store</b>\n\n"
        "<b>🛒 Cara Pembelian:</b>\n"
        "<blockquote>"
        "1. Buka menu <b>Produk</b> lalu tap nomor produk di keyboard bawah.\n"
        "2. Klik <b>Beli Sekarang</b> dan pilih jumlah unit.\n"
        "3. Scan QRIS dinamis lewat e-wallet / m-Banking apa saja.\n"
        "4. Info akun / lisensi terkirim otomatis setelah bayar."
        "</blockquote>\n\n"
        "<b>⌨️ Perintah Cepat:</b>\n"
        "<blockquote>"
        "/start – Menu utama\n"
        "/products – Katalog produk\n"
        f"/status &lt;ref&gt; – Cek status pesanan{admin_line}"
        "</blockquote>\n\n"
        "<i>Hubungi admin jika Anda membutuhkan bantuan lebih lanjut.</i>"
    )
    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🛍️ Produk", callback_data="menu:products"),
            InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main"),
        ]
    ])
    await _safe_edit_or_send_text(update, context, text=text, reply_markup=keyboard)


# ══════════════════════════════════════════════════════════════════════════════
# ADMIN NOTIFICATIONS
# ══════════════════════════════════════════════════════════════════════════════

async def _notify_admin_new_order(order_ref: str, user, product, amount_text: str, qty: int = 1) -> None:
    """Kirim notifikasi order baru ke admin (hanya jika pembeli bukan admin sendiri)."""
    global _app
    if _app is None:
        return
    # Hindari spam jika admin sendiri yang sedang belanja/testing
    if user.id == config.ADMIN_TELEGRAM_ID:
        return
    try:
        qty_str = f" (x{qty})" if qty > 1 else ""
        u_name = html.escape(user.full_name) if user.full_name else "User"
        u_handle = f"@{html.escape(user.username)}" if user.username else "–"
        p_name = html.escape(product['name']) if product else "Produk"
        text = (
            f"🔔 <b>Order Baru Masuk!</b>\n\n"
            f"👤 User   : {u_name} ({u_handle})\n"
            f"🆔 Ref    : <code>{order_ref}</code>\n"
            f"📦 Produk : {p_name}{qty_str}\n"
            f"💰 Nominal: {amount_text}\n"
            f"⏳ Status : PENDING"
        )
        await _dispatch_priority_high(
            lambda: _app.bot.send_message(
                chat_id=config.ADMIN_TELEGRAM_ID,
                text=text,
                parse_mode=ParseMode.HTML,
            )
        )
    except Exception:
        logger.exception("Gagal kirim notifikasi order baru ke admin")


async def send_payment_notification(user_db_id: int, order_ref: str, fulfillment: str) -> None:
    """
    Kirim notifikasi pembayaran berhasil + hasil fulfillment ke user.
    Dipanggil dari webhook.py setelah PAID.
    """
    # Cari telegram_id dari database
    telegram_id = await db.get_user_telegram_id_async(user_db_id)

    if telegram_id is None:
        logger.warning("send_payment_notification: user_db_id=%s tidak ditemukan", user_db_id)
        return

    bot_instance = await _get_bot()

    try:
        order = await db.get_order_by_ref_async(order_ref)
        if order and order["chat_id"] and order["message_id"]:
            try:
                await _dispatch_priority_high(
                    lambda: bot_instance.delete_message(
                        chat_id=order["chat_id"],
                        message_id=order["message_id"],
                    )
                )
            except Exception:
                pass

        buttons = [
            [InlineKeyboardButton("🛍️ Beli Produk Lain", callback_data="menu:products:new")],
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main:new")],
        ]
        new_msg = await _dispatch_priority_high(
            lambda: _send_with_effect(
                bot_instance,
                chat_id=telegram_id,
                text=fulfillment,
                reply_markup=InlineKeyboardMarkup(buttons),
                effect_id=EFFECT_PARTY,
            )
        )
        if new_msg:
            await db.update_order_telegram_msg_async(order_ref, new_msg.chat_id, new_msg.message_id)
            try:
                await _dispatch_priority_high(
                    lambda: bot_instance.pin_chat_message(
                        chat_id=new_msg.chat_id,
                        message_id=new_msg.message_id,
                        disable_notification=False,
                    )
                )
            except Exception as e:
                logger.warning("Gagal pin pesan order %s: %s", order_ref, e)

        # Notifikasi ke admin (hanya jika pembeli bukan admin sendiri)
        if telegram_id != config.ADMIN_TELEGRAM_ID:
            await _dispatch_priority_high(
                lambda: bot_instance.send_message(
                    chat_id=config.ADMIN_TELEGRAM_ID,
                    text=(
                        f"✅ <b>Order Selesai Dibayar</b>\n\n"
                        f"🆔 Ref: <code>{order_ref}</code>\n"
                        f"👤 User ID: {telegram_id}"
                    ),
                    parse_mode=ParseMode.HTML,
                )
            )
    except Exception:
        logger.exception("Gagal kirim notifikasi ke user telegram_id=%s", telegram_id)


def _get_invoice_font(family: str, size: int, bold: bool = False):
    """Muat font TTF untuk template nota dengan fallback Windows & Linux."""
    mono_bold = ["consolab.ttf", "courbd.ttf", "DejaVuSansMono-Bold.ttf", "LiberationMono-Bold.ttf"]
    mono_reg = ["consola.ttf", "cour.ttf", "DejaVuSansMono.ttf", "LiberationMono-Regular.ttf"]
    sans_bold = ["segoeuib.ttf", "arialbd.ttf", "calibrib.ttf", "DejaVuSans-Bold.ttf", "LiberationSans-Bold.ttf"]
    sans_reg = ["segoeui.ttf", "arial.ttf", "calibri.ttf", "DejaVuSans.ttf", "LiberationSans-Regular.ttf"]

    is_mono = family.lower() in ("mono", "consolas", "consola", "cour", "courier")
    if is_mono:
        candidates = (mono_bold if bold else mono_reg) + (sans_bold if bold else sans_reg)
    else:
        candidates = (sans_bold if bold else sans_reg) + (mono_bold if bold else mono_reg)

    for name in candidates:
        try:
            return ImageFont.truetype(name, size)
        except Exception:
            pass
    try:
        return ImageFont.load_default(size=size)
    except Exception:
        return ImageFont.load_default()


def _wrap_text_to_width(
    draw: ImageDraw.ImageDraw,
    text: str,
    font: ImageFont.FreeTypeFont,
    max_width: int,
    max_lines: int = 2,
) -> list[str]:
    """Bungkus teks berdasarkan lebar piksel agar judul produk tidak terpotong terlalu dini."""
    words = text.split()
    if not words:
        return ["-"]

    lines: list[str] = []
    current = ""
    for word in words:
        candidate = f"{current} {word}".strip()
        if draw.textlength(candidate, font=font) <= max_width:
            current = candidate
        else:
            if current:
                lines.append(current)
                current = word
            else:
                lines.append(word)
                current = ""
            if len(lines) == max_lines:
                break

    if len(lines) < max_lines and current:
        lines.append(current)
    elif len(lines) == max_lines and current:
        last = lines[-1]
        while last and draw.textlength(last + "...", font=font) > max_width:
            last = last[:-1].rstrip()
        lines[-1] = (last + "...") if last else "..."

    if len(lines) == max_lines and draw.textlength(lines[-1], font=font) > max_width:
        last = lines[-1]
        while last and draw.textlength(last + "...", font=font) > max_width:
            last = last[:-1].rstrip()
        lines[-1] = (last + "...") if last else "..."

    return lines


def _draw_dashed_line(
    draw: ImageDraw.ImageDraw,
    x1: int,
    x2: int,
    y: int,
    fill: tuple[int, int, int],
    dash: int = 10,
    gap: int = 8,
    width: int = 2,
) -> None:
    """Gambar garis putus-putus horizontal bergaya garis sobek nota."""
    x = x1
    while x < x2:
        seg_end = min(x + dash, x2)
        draw.line([(x, y), (seg_end, y)], fill=fill, width=width)
        x += dash + gap


def _draw_rubber_stamp(
    base_img: Image.Image,
    center_x: int,
    center_y: int,
    label: str,
    font: ImageFont.FreeTypeFont,
    ink_color: tuple[int, int, int],
    angle: float = 7.0,
) -> None:
    """Tempel stempel persegi 'LUNAS' bergaya cap toko fisik pada layer RGBA."""
    stamp_w, stamp_h = 220, 84
    stamp = Image.new("RGBA", (stamp_w, stamp_h), (0, 0, 0, 0))
    s_draw = ImageDraw.Draw(stamp)

    # Bingkai ganda khas stempel karet toko
    s_draw.rounded_rectangle(
        [4, 4, stamp_w - 5, stamp_h - 5],
        radius=6,
        outline=(*ink_color, 215),
        width=4,
    )
    s_draw.rounded_rectangle(
        [11, 11, stamp_w - 12, stamp_h - 12],
        radius=4,
        outline=(*ink_color, 175),
        width=2,
    )

    bbox = s_draw.textbbox((0, 0), label, font=font)
    tw = bbox[2] - bbox[0]
    th = bbox[3] - bbox[1]
    tx = (stamp_w - tw) // 2 - bbox[0]
    ty = (stamp_h - th) // 2 - bbox[1]
    s_draw.text((tx, ty), label, fill=(*ink_color, 225), font=font)

    rotated = stamp.rotate(angle, resample=Image.Resampling.BICUBIC, expand=True)
    paste_x = center_x - rotated.width // 2
    paste_y = center_y - rotated.height // 2
    base_img.paste(rotated, (paste_x, paste_y), rotated)


_INVOICE_BASE_TEMPLATE: Image.Image | None = None
_INVOICE_BASE_TEMPLATE_LOCK = threading.Lock()


def _get_invoice_base_template() -> Image.Image:
    """Render and cache the static invoice paper, shadow, notches, and header divider."""
    global _INVOICE_BASE_TEMPLATE
    template = _INVOICE_BASE_TEMPLATE
    if template is None:
        with _INVOICE_BASE_TEMPLATE_LOCK:
            template = _INVOICE_BASE_TEMPLATE
            if template is None:
                width, height = 1080, 1080
                desk_bg = (232, 226, 214)
                paper_bg = (252, 251, 247)
                paper_edge = (214, 208, 196)

                img = Image.new("RGBA", (width, height), (*desk_bg, 255))

                # Geometri kertas nota dengan tepi gerigi atas & bawah
                p_left, p_right = 140, 940
                p_top, p_bottom = 58, 1022
                tooth_w, tooth_h = 20, 10

                poly_points: list[tuple[int, int]] = [(p_left, p_top + tooth_h)]
                for x in range(p_left, p_right, tooth_w):
                    poly_points.append((x + tooth_w // 2, p_top))
                    poly_points.append((min(x + tooth_w, p_right), p_top + tooth_h))
                poly_points.append((p_right, p_bottom - tooth_h))
                for x in range(p_right, p_left, -tooth_w):
                    poly_points.append((x - tooth_w // 2, p_bottom))
                    poly_points.append((max(x - tooth_w, p_left), p_bottom - tooth_h))

                # Bayangan tunggal untuk memisahkan kertas nota dari alas meja
                shadow_layer = Image.new("RGBA", (width, height), (0, 0, 0, 0))
                sh_draw = ImageDraw.Draw(shadow_layer)
                shifted_poly = [(px, py + 12) for (px, py) in poly_points]
                sh_draw.polygon(shifted_poly, fill=(65, 55, 42, 42))
                shadow_layer = shadow_layer.filter(ImageFilter.GaussianBlur(radius=14))
                img = Image.alpha_composite(img, shadow_layer)

                draw = ImageDraw.Draw(img)
                draw.polygon(poly_points, fill=(*paper_bg, 255))
                draw.line(poly_points + [poly_points[0]], fill=(*paper_edge, 255), width=2)

                # Takik sobekan setengah lingkaran murni di sisi dalam kertas (die-cut notch)
                notch_y, notch_r = 248, 12
                # Kiri: potong ke dalam kertas (arc -90..90), kanan: potong ke dalam kertas (arc 90..270)
                draw.pieslice(
                    [p_left - notch_r, notch_y - notch_r, p_left + notch_r, notch_y + notch_r],
                    start=-90,
                    end=90,
                    fill=(*desk_bg, 255),
                )
                draw.arc(
                    [p_left - notch_r, notch_y - notch_r, p_left + notch_r, notch_y + notch_r],
                    start=-90,
                    end=90,
                    fill=(*paper_edge, 255),
                    width=2,
                )
                draw.pieslice(
                    [p_right - notch_r, notch_y - notch_r, p_right + notch_r, notch_y + notch_r],
                    start=90,
                    end=270,
                    fill=(*desk_bg, 255),
                )
                draw.arc(
                    [p_right - notch_r, notch_y - notch_r, p_right + notch_r, notch_y + notch_r],
                    start=90,
                    end=270,
                    fill=(*paper_edge, 255),
                    width=2,
                )

                _draw_dashed_line(
                    draw, p_left + 28, p_right - 28, notch_y, fill=paper_edge, dash=12, gap=9, width=2
                )

                _INVOICE_BASE_TEMPLATE = img
                template = img
    return template.copy()


def generate_invoice_image(
    order_ref: str,
    product_name: str,
    qty: int,
    total_amount: int,
    buyer_name: str,
    waktu_str: str,
    store_channel: str = "@nelstores",
) -> io.BytesIO:
    """Generate gambar nota/struk kertas klasik Sonel Store (1080x1080)."""
    # Palet template nota klasik: alas batu hangat, kertas krem, tinta arang, 1 tinta stempel
    paper_edge = (214, 208, 196)
    ink_primary = (28, 25, 23)
    ink_muted = (87, 83, 78)
    rule_soft = (224, 218, 207)
    rule_strong = (68, 64, 60)
    stamp_ink = (22, 101, 52)

    p_left, p_right = 140, 940
    img = _get_invoice_base_template()
    draw = ImageDraw.Draw(img)

    # Tipografi: sans-serif untuk identitas toko/produk/total, monospace untuk data struk
    font_brand = _get_invoice_font("sans", 44, bold=True)
    font_sub = _get_invoice_font("mono", 20, bold=False)
    font_label = _get_invoice_font("mono", 18, bold=True)
    font_meta = _get_invoice_font("mono", 22, bold=True)
    font_meta_reg = _get_invoice_font("mono", 22, bold=False)
    font_prod = _get_invoice_font("sans", 31, bold=True)
    font_total_lbl = _get_invoice_font("mono", 19, bold=True)
    font_total_val = _get_invoice_font("sans", 56, bold=True)
    font_stamp = _get_invoice_font("mono", 36, bold=True)
    font_footer_main = _get_invoice_font("sans", 22, bold=True)
    font_footer_sub = _get_invoice_font("mono", 18, bold=False)

    cx = (p_left + p_right) // 2
    in_left = p_left + 64
    in_right = p_right - 64

    # 1. Header Toko (Tengah)
    brand_text = "SONEL STORE"
    brand_w = draw.textlength(brand_text, font=font_brand)
    draw.text((cx - brand_w / 2, 108), brand_text, fill=ink_primary, font=font_brand)

    sub_text = "BUKTI PEMBAYARAN RESMI"
    sub_w = draw.textlength(sub_text, font=font_sub)
    draw.text((cx - sub_w / 2, 168), sub_text, fill=ink_muted, font=font_sub)

    # 2. Metadata Order & Waktu (2 kolom asimetris)
    meta_y = 282
    draw.text((in_left, meta_y), "NO. ORDER", fill=ink_muted, font=font_label)
    draw.text((in_left, meta_y + 28), order_ref, fill=ink_primary, font=font_meta)

    waktu_lbl = "WAKTU TRANSAKSI"
    waktu_lbl_w = draw.textlength(waktu_lbl, font=font_label)
    waktu_val_w = draw.textlength(waktu_str, font=font_meta_reg)
    draw.text((in_right - waktu_lbl_w, meta_y), waktu_lbl, fill=ink_muted, font=font_label)
    draw.text((in_right - waktu_val_w, meta_y + 28), waktu_str, fill=ink_primary, font=font_meta_reg)

    draw.line([(in_left, 368), (in_right, 368)], fill=rule_strong, width=2)

    # 3. Tabel Item Produk
    tbl_y = 390
    qty_col_x = in_right - 210
    draw.text((in_left, tbl_y), "ITEM", fill=ink_muted, font=font_label)

    qty_hdr = "QTY"
    qty_hdr_w = draw.textlength(qty_hdr, font=font_label)
    draw.text((qty_col_x - qty_hdr_w, tbl_y), qty_hdr, fill=ink_muted, font=font_label)

    hrg_hdr = "JUMLAH"
    hrg_hdr_w = draw.textlength(hrg_hdr, font=font_label)
    draw.text((in_right - hrg_hdr_w, tbl_y), hrg_hdr, fill=ink_muted, font=font_label)

    draw.line([(in_left, 424), (in_right, 424)], fill=rule_soft, width=2)

    fmt_rupiah = f"Rp {total_amount:,.0f}".replace(",", ".")
    qty_str = f"{qty}x"
    qty_w = draw.textlength(qty_str, font=font_meta)
    hrg_w = draw.textlength(fmt_rupiah, font=font_meta)

    prod_max_w = max(220, int(qty_col_x - qty_w - in_left - 34))
    prod_lines = _wrap_text_to_width(draw, product_name, font_prod, prod_max_w, max_lines=2)

    item_y = 446
    for idx, line in enumerate(prod_lines):
        draw.text((in_left, item_y + idx * 40), line, fill=ink_primary, font=font_prod)

    draw.text((qty_col_x - qty_w, item_y + 6), qty_str, fill=ink_primary, font=font_meta)
    draw.text((in_right - hrg_w, item_y + 6), fmt_rupiah, fill=ink_primary, font=font_meta)

    sub_div_y = item_y + (len(prod_lines) * 40) + 28
    _draw_dashed_line(draw, in_left, in_right, sub_div_y, fill=rule_soft, dash=8, gap=8, width=2)

    # 4. Rincian Tambahan (tanpa kolom titik dua mengambang)
    detail_rows = [
        ("Pembeli", buyer_name or "-", ink_primary),
        ("Metode", "QRIS (Instant)", ink_primary),
        ("Status", "Pembayaran Diterima", stamp_ink),
    ]
    curr_y = sub_div_y + 24
    for lbl, val, val_color in detail_rows:
        draw.text((in_left, curr_y), lbl, fill=ink_muted, font=font_meta_reg)
        val_w = draw.textlength(val, font=font_meta)
        draw.text((in_right - val_w, curr_y), val, fill=val_color, font=font_meta)
        curr_y += 42

    # 5. Blok Total & Stempel LUNAS
    tot_div_y = 720
    draw.line([(in_left, tot_div_y), (in_right, tot_div_y)], fill=rule_strong, width=2)
    draw.line([(in_left, tot_div_y + 6), (in_right, tot_div_y + 6)], fill=rule_strong, width=1)

    _draw_rubber_stamp(
        img,
        center_x=in_left + 115,
        center_y=808,
        label="LUNAS",
        font=font_stamp,
        ink_color=stamp_ink,
        angle=7.0,
    )
    draw = ImageDraw.Draw(img)

    tot_lbl = "TOTAL DIBAYAR"
    tot_lbl_w = draw.textlength(tot_lbl, font=font_total_lbl)
    draw.text((in_right - tot_lbl_w, 752), tot_lbl, fill=ink_muted, font=font_total_lbl)

    tot_val_w = draw.textlength(fmt_rupiah, font=font_total_val)
    draw.text((in_right - tot_val_w, 780), fmt_rupiah, fill=ink_primary, font=font_total_val)

    # 6. Footer Nota
    foot_div_y = 886
    _draw_dashed_line(draw, in_left, in_right, foot_div_y, fill=paper_edge, dash=10, gap=8, width=2)

    thanks_text = "Terima kasih telah berbelanja di Sonel Store"
    thanks_w = draw.textlength(thanks_text, font=font_footer_main)
    draw.text((cx - thanks_w / 2, 912), thanks_text, fill=ink_primary, font=font_footer_main)

    ch_label = store_channel.strip() if store_channel and store_channel.strip() else "@nelstores"
    foot_sub = f"Nota diterbitkan otomatis untuk order {ch_label}"
    foot_sub_w = draw.textlength(foot_sub, font=font_footer_sub)
    draw.text((cx - foot_sub_w / 2, 948), foot_sub, fill=ink_muted, font=font_footer_sub)

    bio = io.BytesIO()
    bio.name = "invoice.jpg"
    img.convert("RGB").save(bio, "JPEG", quality=95)
    bio.seek(0)
    return bio


async def generate_invoice_image_async(**kwargs: Any) -> io.BytesIO:
    """Offload synchronous invoice image rendering to a worker thread."""
    return await asyncio.to_thread(generate_invoice_image, **kwargs)


def _normalize_channel_id(raw_channel: str) -> str:
    """Normalisasi target channel (username/@handle/t.me link/ID numerik)."""
    ch = (raw_channel or "").strip()
    if not ch:
        return ""
    for prefix in ("https://t.me/", "http://t.me/", "t.me/"):
        if ch.lower().startswith(prefix):
            ch = ch[len(prefix):].strip("/")
            break
    if not ch:
        return ""
    if ch.startswith("@"):
        return ch
    if ch.lstrip("-").isdigit():
        return ch
    return f"@{ch}"


async def _send_channel_with_retry(coro_factory, *, max_attempts: int = 3) -> Any:
    """Kirim request Telegram ke channel dengan retry terbatas untuk error jaringan/flood."""
    for attempt in range(1, max_attempts + 1):
        try:
            return await _dispatch_priority_high(coro_factory)
        except RetryAfter as exc:
            if attempt >= max_attempts:
                raise
            retry_after = exc.retry_after
            wait_s = (
                retry_after.total_seconds()
                if isinstance(retry_after, timedelta)
                else float(retry_after)
            )
            await asyncio.sleep(max(0.0, wait_s) + 0.3)
        except (TimedOut, NetworkError):
            if attempt >= max_attempts:
                raise
            await asyncio.sleep(float(attempt))


async def _send_channel_invoice(
    order_ref: str,
    order,
    *,
    notify_admin_on_error: bool = True,
) -> tuple[bool, str]:
    """
    Kirim invoice / struk transaksi sukses beserta gambar JPG ke channel Telegram (@nelstores).
    Otomatis menyensor username pembeli dan menjaga privasi detail akun/lisensi.
    Mengembalikan (berhasil, pesan_error).
    """
    channel = _normalize_channel_id(getattr(config, "FORCE_SUB_CHANNEL", "@nelstores"))
    if not channel:
        logger.warning("FORCE_SUB_CHANNEL kosong, skip kirim invoice channel untuk order %s", order_ref)
        return False, "FORCE_SUB_CHANNEL kosong"

    bot_instance: Bot | None = None
    try:
        bot_instance = await _get_bot()

        product = await db.get_product_async(order["product_id"], include_inactive=True)
        prod_name_raw = product["name"] if product else "Produk"
        prod_name_esc = html.escape(prod_name_raw)
        qty = order["qty"] if ("qty" in order.keys() and order["qty"]) else 1
        total_amount = (order["final_amount"] if "final_amount" in order.keys() else None) or (order["base_amount"] if "base_amount" in order.keys() else 0) or 0
        created_at = order["created_at"] if "created_at" in order.keys() else ""
        if created_at and len(created_at) >= 19:
            waktu_str = created_at[:19]
        else:
            waktu_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

        # Ambil data buyer dari DB
        buyer_text = "Pelanggan Setia"
        user_row = await db.get_user_summary_async(order["user_id"])
        if user_row:
            if user_row["username"]:
                uname = user_row["username"]
                if len(uname) > 2:
                    masked = uname[0] + "***" + uname[-1]
                else:
                    masked = uname[0] + "***"
                buyer_text = f"@{masked}"
            elif user_row["full_name"]:
                fname = user_row["full_name"]
                buyer_text = fname[:15]

        qty_str = f"{qty}" if qty > 1 else "1"
        buyer_esc = html.escape(buyer_text)

        invoice_text = (
            f"🧾 <b>INVOICE PEMBELIAN BERHASIL</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"🆔 <b>Order ID:</b> <code>{order_ref}</code>\n"
            f"📦 <b>Produk:</b> {prod_name_esc}\n"
            f"🔢 <b>Jumlah:</b> {qty_str}\n"
            f"💰 <b>Total Bayar:</b> <b>{_fmt_rupiah(total_amount)}</b>\n"
            f"💳 <b>Metode:</b> QRIS Real-Time\n"
            f"👤 <b>Pembeli:</b> {buyer_esc}\n"
            f"📅 <b>Waktu:</b> {waktu_str}\n"
            f"📊 <b>Status:</b> ✅ <b>PAID / LUNAS</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━\n"
            f"✨ <i>Pesanan telah diproses &amp; dikirim otomatis oleh bot.</i>\n"
            f"🛍️ <i>Mau order juga? Klik tombol di bawah:</i>"
        )

        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("🛒 Beli Sekarang via Bot", url="https://t.me/Sonelzbot")]
        ])

        # Generate gambar struk JPG otomatis (jika Pillow gagal, fallback kirim invoice teks)
        photo_bytes: bytes | None = None
        try:
            photo_bio = await generate_invoice_image_async(
                order_ref=order_ref,
                product_name=prod_name_raw,
                qty=qty,
                total_amount=total_amount,
                buyer_name=buyer_text,
                waktu_str=f"{waktu_str} WIB",
                store_channel=channel,
            )
            photo_bytes = photo_bio.getvalue()
        except Exception:
            logger.exception("Gagal merender gambar invoice %s; fallback ke invoice teks", order_ref)

        def _make_photo_buffer() -> io.BytesIO:
            assert photo_bytes is not None
            buf = io.BytesIO(photo_bytes)
            buf.name = "invoice.jpg"
            return buf

        sent_msg = None
        if photo_bytes:
            try:
                sent_msg = await _send_channel_with_retry(
                    lambda: bot_instance.send_photo(
                        chat_id=channel,
                        photo=_make_photo_buffer(),
                        caption=invoice_text,
                        reply_markup=keyboard,
                        parse_mode=ParseMode.HTML,
                    )
                )
            except Exception:
                logger.exception(
                    "Gagal kirim foto invoice %s ke %s; mencoba fallback teks",
                    order_ref,
                    channel,
                )

        if sent_msg is None:
            sent_msg = await _send_channel_with_retry(
                lambda: bot_instance.send_message(
                    chat_id=channel,
                    text=invoice_text,
                    reply_markup=keyboard,
                    parse_mode=ParseMode.HTML,
                )
            )

        msg_id = getattr(sent_msg, "message_id", None)
        if isinstance(msg_id, int):
            try:
                await db.update_order_channel_invoice_async(order_ref, msg_id)
            except Exception:
                logger.warning("Gagal mencatat channel_invoice_msg_id untuk order %s", order_ref)

        log_invoice(f"Struk order {order_ref} ({prod_name_raw}) berhasil diposting ke {channel}")
        return True, ""
    except Exception as e:
        logger.exception("Gagal posting invoice %s ke channel %s", order_ref, channel)
        log_error(f"Gagal posting invoice {order_ref} ke channel {channel}", str(e))
        admin_id = getattr(config, "ADMIN_TELEGRAM_ID", None)
        if notify_admin_on_error and bot_instance is not None and admin_id:
            try:
                err_preview = html.escape(str(e)[:300])
                await _dispatch_priority_high(
                    lambda: bot_instance.send_message(
                        chat_id=admin_id,
                        text=(
                            f"⚠️ <b>Gagal Posting Invoice ke Channel</b>\n\n"
                            f"🆔 Ref: <code>{html.escape(str(order_ref))}</code>\n"
                            f"📢 Channel: <code>{html.escape(channel)}</code>\n"
                            f"❌ Error: <code>{err_preview}</code>"
                        ),
                        parse_mode=ParseMode.HTML,
                    )
                )
            except Exception:
                logger.exception("Gagal mengirim notifikasi error invoice %s ke admin", order_ref)
        return False, str(e)


# ══════════════════════════════════════════════════════════════════════════════
# INISIALISASI BOT
# ══════════════════════════════════════════════════════════════════════════════

async def post_init(application: Application) -> None:
    """Inisialisasi async DB, daftarkan command ke BotFather, dan jalankan sweeper."""
    global _payment_sweeper_task, _payment_sweeper_stop_event, _outbound_limiter, _broadcast_manager

    await db.init_db_async()

    _outbound_limiter = PriorityOutboundLimiter()
    await _outbound_limiter.start()
    _broadcast_manager = BroadcastManager(bot=application.bot, limiter=_outbound_limiter)
    await _broadcast_manager.resume_pending_jobs()

    # BUG-08: Daftarkan command publik (tanpa /admin) untuk semua user
    public_commands = [
        BotCommand("start",    "Menu utama"),
        BotCommand("products", "Lihat daftar produk"),
        BotCommand("status",   "Cek status pesanan"),
    ]
    # Command khusus admin (termasuk /admin, /broadcast, /promo, /invoice) hanya untuk Owner
    admin_commands = public_commands + [
        BotCommand("admin",     "👑 Panel Owner (Kelola Produk & Stok)"),
        BotCommand("broadcast", "📢 Broadcast pesan ke semua pengguna"),
        BotCommand("promo",     "📣 Generate pesan promo katalog produk"),
        BotCommand("invoice",   "🧾 Kirim / kirim ulang invoice order ke channel"),
    ]
    try:
        await application.bot.set_my_commands(public_commands, scope=BotCommandScopeDefault())
        await application.bot.set_my_commands(
            admin_commands,
            scope=BotCommandScopeChat(chat_id=config.ADMIN_TELEGRAM_ID),
        )
        logger.info("Bot commands berhasil didaftarkan (publik + admin scope).")
    except Exception:
        logger.exception("Gagal mendaftarkan bot commands ke Telegram")

    # Jalankan centralized payment sweeper tunggal untuk memantau seluruh order PENDING
    _payment_sweeper_stop_event = asyncio.Event()
    _payment_sweeper_task = application.create_task(
        _payment_sweeper_loop(_payment_sweeper_stop_event)
    )

    # Jalankan embedded FastAPI webhook server di event loop yang sama
    _start_embedded_webhook(application)


def _start_embedded_webhook(application: Application) -> None:
    """Jalankan Uvicorn webhook server di background task bersama bot.py."""
    global _webhook_server, _webhook_task

    if __name__ == "__main__":
        sys.modules.setdefault("bot", sys.modules[__name__])

    if os.getenv("ENABLE_WEBHOOK", "true").strip().lower() in ("0", "false", "no"):
        logger.info("Embedded webhook dinonaktifkan oleh ENABLE_WEBHOOK.")
        return

    if config.WEBHOOK_PORT <= 0:
        return

    try:
        import uvicorn
        from webhook import app as webhook_app
    except Exception:
        logger.exception("Gagal mengimpor uvicorn/webhook; webhook embedded tidak dijalankan.")
        return

    class _EmbeddedUvicornServer(uvicorn.Server):
        """Nonaktifkan signal handler Uvicorn agar tidak bentrok dengan python-telegram-bot."""

        def install_signal_handlers(self) -> None:
            return None

    uv_config = uvicorn.Config(
        webhook_app,
        host=config.WEBHOOK_HOST,
        port=config.WEBHOOK_PORT,
        log_level="info",
        log_config=None,
    )
    server = _EmbeddedUvicornServer(uv_config)
    _webhook_server = server

    async def _run_webhook() -> None:
        try:
            await server.serve()
        except (SystemExit, Exception) as exc:
            logger.error(
                "Embedded webhook berhenti (%s:%s): %s",
                config.WEBHOOK_HOST,
                config.WEBHOOK_PORT,
                exc,
            )

    _webhook_task = application.create_task(_run_webhook())
    logger.info(
        "Embedded webhook server dijalankan di http://%s:%s",
        config.WEBHOOK_HOST,
        config.WEBHOOK_PORT,
    )


async def _stop_embedded_webhook() -> None:
    """Hentikan embedded Uvicorn webhook server secara graceful saat bot shutdown."""
    global _webhook_server, _webhook_task
    if _webhook_server is not None:
        _webhook_server.should_exit = True
    if _webhook_task is not None:
        try:
            await _webhook_task
        except (asyncio.CancelledError, SystemExit, Exception):
            pass
    _webhook_server = None
    _webhook_task = None


async def global_error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handler global untuk mencatat error Telegram dengan rapi di terminal."""
    err = context.error
    if not err:
        return
    err_str = str(err)
    if "Message is not modified" in err_str or "Query is too old" in err_str:
        return
    log_error("Telegram Exception", err_str)


async def post_shutdown(application: Application) -> None:
    """Bersihkan resource koneksi eksternal dan sweeper saat bot shutdown."""
    global _payment_sweeper_task, _payment_sweeper_stop_event, _outbound_limiter, _broadcast_manager
    await _drain_background_tasks()
    if _broadcast_manager is not None:
        try:
            await _broadcast_manager.stop()
        except Exception:
            logger.exception("Gagal menghentikan broadcast manager saat shutdown")
        _broadcast_manager = None
    if _outbound_limiter is not None:
        try:
            await _outbound_limiter.stop()
        except Exception:
            logger.exception("Gagal menghentikan outbound limiter saat shutdown")
        _outbound_limiter = None

    if _payment_sweeper_stop_event is not None:
        _payment_sweeper_stop_event.set()
    if _payment_sweeper_task is not None:
        _payment_sweeper_task.cancel()
        try:
            await _payment_sweeper_task
        except (asyncio.CancelledError, Exception):
            pass
    _payment_sweeper_task = None
    _payment_sweeper_stop_event = None

    try:
        await _stop_embedded_webhook()
    except Exception:
        logger.exception("Gagal menghentikan embedded webhook saat shutdown")
    try:
        await paykita.close_client()
    except Exception:
        logger.exception("Gagal menutup PayKita HTTP client saat shutdown")
    try:
        await db.close_db_async()
    except Exception:
        logger.exception("Gagal menutup async database saat shutdown")


def create_application() -> Application:
    """Buat dan konfigurasi Application bot."""
    global _app

    request = _build_telegram_request()

    application = (
        Application.builder()
        .token(config.TELEGRAM_BOT_TOKEN)
        .request(request)
        .concurrent_updates(True)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    # Register handlers
    application.add_handler(CommandHandler("start",     cmd_start))
    application.add_handler(CommandHandler("products",  cmd_products))
    application.add_handler(CommandHandler("status",    cmd_status))
    application.add_handler(CommandHandler("admin",     cmd_admin))
    application.add_handler(CommandHandler("broadcast", cmd_broadcast))
    application.add_handler(CommandHandler("promo",     cmd_promo))
    application.add_handler(CommandHandler("invoice",   cmd_invoice))
    application.add_handler(CallbackQueryHandler(callback_handler))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_input))

    # Error handler global
    application.add_error_handler(global_error_handler)

    _app = application
    return application


# ══════════════════════════════════════════════════════════════════════════════
# ── ENTRYPOINT (jalankan bot secara standalone) ──────────────────────────────
# ══════════════════════════════════════════════════════════════════════════════

def main() -> None:
    if __name__ == "__main__":
        sys.modules.setdefault("bot", sys.modules[__name__])

    logging.basicConfig(
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        level=logging.INFO,
    )

    # Matikan log verbose httpx & httpcore agar token bot di URL tidak bocor ke log
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)

    db.init_db()

    application = create_application()

    # Cetak banner terminal modern & aesthetic
    print_startup_banner()

    try:
        application.run_polling(allowed_updates=Update.ALL_TYPES)
    except (KeyboardInterrupt, SystemExit):
        print(f"\n{C_YELLOW}[INFO] Bot dihentikan oleh pengguna.{C_RESET}")


if __name__ == "__main__":
    main()
