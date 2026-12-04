from __future__ import annotations

import asyncio
import logging
from typing import Any

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.constants import ParseMode
from telegram.error import BadRequest, Forbidden

import database as db
from outbound import PriorityOutboundLimiter

logger = logging.getLogger(__name__)

_INACTIVE_BAD_REQUEST_TOKENS = (
    "chat not found",
    "user is deactivated",
    "bot was blocked",
)


class BroadcastAlreadyRunningError(RuntimeError):
    """Raised when attempting to start a broadcast while another is still running."""


class BroadcastManager:
    """Persistent, resumable broadcast engine backed by PriorityOutboundLimiter."""

    def __init__(
        self,
        bot: Any,
        limiter: PriorityOutboundLimiter,
        checkpoint_interval: int = 25,
        chunk_size: int = 12,
        progress_interval: float = 4.0,
    ) -> None:
        self._bot = bot
        self._limiter = limiter
        self._checkpoint_interval = max(1, int(checkpoint_interval))
        self._chunk_size = max(1, int(chunk_size))
        self._progress_interval = max(0.5, float(progress_interval))
        self._active_task: asyncio.Task[None] | None = None
        self._active_job_id: int | None = None
        self._start_lock = asyncio.Lock()

    @property
    def is_running(self) -> bool:
        return self._active_task is not None and not self._active_task.done()

    @property
    def active_job_id(self) -> int | None:
        return self._active_job_id if self.is_running else None

    async def enqueue_and_start(
        self,
        admin_id: int,
        text: str,
        status_chat_id: int | None = None,
        status_message_id: int | None = None,
    ) -> int:
        """Persist a RUNNING broadcast job and launch it in the background."""
        async with self._start_lock:
            if self.is_running:
                raise BroadcastAlreadyRunningError("Broadcast sebelumnya masih berjalan.")

            total_users = await db.get_active_user_count_async()
            job_id = await db.create_broadcast_job_async(admin_id, text, total_users)
            self._active_job_id = job_id
            self._active_task = asyncio.create_task(
                self._run_job(job_id, status_chat_id, status_message_id)
            )
            return job_id

    async def resume_pending_jobs(self) -> int | None:
        """Resume interrupted RUNNING broadcast jobs after a bot restart."""
        async with self._start_lock:
            if self.is_running:
                return self._active_job_id

            running_jobs = await db.get_running_broadcast_jobs_async()
            if not running_jobs:
                return None

            # Mark older stale RUNNING jobs as CANCELLED and resume the latest one.
            for stale in running_jobs[:-1]:
                await db.finish_broadcast_job_async(
                    int(stale["id"]),
                    status="CANCELLED",
                )

            latest = running_jobs[-1]
            job_id = int(latest["id"])
            self._active_job_id = job_id
            self._active_task = asyncio.create_task(self._run_job(job_id, None, None))
            return job_id

    async def wait_current_job(self) -> None:
        """Wait for the currently active broadcast job task to finish."""
        if self._active_task is not None:
            await self._active_task

    async def stop(self) -> None:
        """Gracefully cancel the active broadcast job and wait for checkpoint flush."""
        if self._active_task is not None and not self._active_task.done():
            self._active_task.cancel()
            await asyncio.gather(self._active_task, return_exceptions=True)
        self._active_task = None
        self._active_job_id = None

    async def _deliver_one(self, user_row: Any, text: str) -> tuple[int, int, str]:
        user_db_id = int(user_row["id"])
        tg_id = int(user_row["telegram_id"])

        try:
            await self._limiter.run(
                priority=1,
                coro_factory=lambda: self._bot.send_message(
                    chat_id=tg_id,
                    text=text,
                    parse_mode=ParseMode.HTML,
                ),
                retry_on_flood=True,
            )
            return (user_db_id, tg_id, "sent")
        except Forbidden:
            return (user_db_id, tg_id, "inactive")
        except BadRequest as exc:
            err_lower = str(exc).lower()
            if any(tok in err_lower for tok in _INACTIVE_BAD_REQUEST_TOKENS):
                return (user_db_id, tg_id, "inactive")
            if "can't parse entities" in err_lower or "parse" in err_lower:
                try:
                    await self._limiter.run(
                        priority=1,
                        coro_factory=lambda: self._bot.send_message(
                            chat_id=tg_id,
                            text=text,
                            parse_mode=None,
                        ),
                        retry_on_flood=True,
                    )
                    return (user_db_id, tg_id, "sent")
                except Forbidden:
                    return (user_db_id, tg_id, "inactive")
                except BadRequest as retry_exc:
                    retry_lower = str(retry_exc).lower()
                    if any(tok in retry_lower for tok in _INACTIVE_BAD_REQUEST_TOKENS):
                        return (user_db_id, tg_id, "inactive")
                    return (user_db_id, tg_id, "failed")
                except Exception:
                    return (user_db_id, tg_id, "failed")
            return (user_db_id, tg_id, "failed")
        except Exception:
            return (user_db_id, tg_id, "failed")

    async def _flush_checkpoint(
        self,
        job_id: int,
        last_user_id: int,
        sent_count: int,
        fail_count: int,
        inactive_tg_ids: list[int],
    ) -> None:
        if inactive_tg_ids:
            await db.mark_users_inactive_async(inactive_tg_ids)
            inactive_tg_ids.clear()
        await db.update_broadcast_checkpoint_async(
            job_id=job_id,
            last_user_id=last_user_id,
            sent_count=sent_count,
            fail_count=fail_count,
        )

    async def _update_progress_message(
        self,
        status_chat_id: int,
        status_message_id: int,
        sent_count: int,
        fail_count: int,
        total_users: int,
    ) -> None:
        processed = sent_count + fail_count
        progress_text = (
            f"⏳ <b>Sedang Mengirim Broadcast...</b>\n\n"
            f"📤 Diproses: <b>{processed}/{total_users}</b>\n"
            f"✅ Terkirim: <b>{sent_count}</b> | ❌ Gagal: <b>{fail_count}</b>"
        )
        try:
            await self._limiter.run(
                priority=0,
                coro_factory=lambda: self._bot.edit_message_text(
                    chat_id=status_chat_id,
                    message_id=status_message_id,
                    text=progress_text,
                    parse_mode=ParseMode.HTML,
                ),
            )
        except Exception:
            pass

    async def _send_final_report(
        self,
        admin_id: int,
        sent_count: int,
        fail_count: int,
        total_users: int,
    ) -> None:
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("⚙️ Panel Owner", callback_data="admin:stock")],
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
        ])
        report_text = (
            f"🎉 <b>Laporan Pengiriman Broadcast Selesai!</b>\n\n"
            f"✅ Berhasil Terkirim : <b>{sent_count}</b>\n"
            f"❌ Gagal / Diblokir : <b>{fail_count}</b>\n"
            f"📊 Total Sasaran : <b>{total_users} Pengguna</b>"
        )
        try:
            await self._limiter.run(
                priority=0,
                coro_factory=lambda: self._bot.send_message(
                    chat_id=admin_id,
                    text=report_text,
                    reply_markup=keyboard,
                    parse_mode=ParseMode.HTML,
                ),
            )
        except Exception:
            logger.exception("Gagal mengirim laporan selesai broadcast ke admin %s", admin_id)

    async def _send_error_report(
        self,
        admin_id: int,
        job_id: int,
        sent_count: int,
        fail_count: int,
        total_users: int,
    ) -> None:
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("⚙️ Panel Owner", callback_data="admin:stock")],
            [InlineKeyboardButton("🏠 Menu Utama", callback_data="menu:main")],
        ])
        report_text = (
            f"❌ <b>Broadcast Gagal di Tengah Jalan (Job #{job_id})</b>\n\n"
            f"✅ Terkirim Sebelum Error : <b>{sent_count}</b>\n"
            f"❌ Gagal / Diblokir : <b>{fail_count}</b>\n"
            f"📊 Total Sasaran : <b>{total_users} Pengguna</b>\n\n"
            f"<i>Checkpoint terakhir telah disimpan. Silakan cek log terminal untuk detail error.</i>"
        )
        try:
            await self._limiter.run(
                priority=0,
                coro_factory=lambda: self._bot.send_message(
                    chat_id=admin_id,
                    text=report_text,
                    reply_markup=keyboard,
                    parse_mode=ParseMode.HTML,
                ),
            )
        except Exception:
            logger.exception("Gagal mengirim laporan error broadcast ke admin %s", admin_id)

    async def _run_job(
        self,
        job_id: int,
        status_chat_id: int | None,
        status_message_id: int | None,
    ) -> None:
        job_loaded = False
        admin_id: int | None = None
        total_users = 0
        last_user_id = 0
        sent_count = 0
        fail_count = 0
        inactive_tg_ids: list[int] = []

        try:
            job = await db.get_broadcast_job_async(job_id)
            if not job or job["status"] != "RUNNING":
                return

            admin_id = int(job["admin_id"])
            message_text = job["message_text"]
            total_users = int(job["total_users"] or 0)
            last_user_id = int(job["last_user_id"] or 0)
            sent_count = int(job["sent_count"] or 0)
            fail_count = int(job["fail_count"] or 0)
            job_loaded = True

            logger.info(
                "Memulai broadcast job %s (target=%s, resume_after=%s)",
                job_id,
                total_users,
                last_user_id,
            )

            users = await db.get_all_active_users_async(after_user_id=last_user_id)
            effective_chunk = max(1, min(self._chunk_size, self._checkpoint_interval))
            processed_since_flush = 0

            loop = asyncio.get_running_loop()
            last_progress_at = loop.time()

            for idx in range(0, len(users), effective_chunk):
                chunk = users[idx : idx + effective_chunk]
                results = await asyncio.gather(
                    *(self._deliver_one(u, message_text) for u in chunk)
                )

                for user_db_id, tg_id, status_str in results:
                    if user_db_id > last_user_id:
                        last_user_id = user_db_id
                    if status_str == "sent":
                        sent_count += 1
                    elif status_str == "inactive":
                        fail_count += 1
                        inactive_tg_ids.append(tg_id)
                    else:
                        fail_count += 1

                processed_since_flush += len(chunk)
                if processed_since_flush >= self._checkpoint_interval:
                    await self._flush_checkpoint(
                        job_id,
                        last_user_id,
                        sent_count,
                        fail_count,
                        inactive_tg_ids,
                    )
                    processed_since_flush = 0

                if (
                    status_chat_id is not None
                    and status_message_id is not None
                    and (loop.time() - last_progress_at) >= self._progress_interval
                ):
                    await self._update_progress_message(
                        status_chat_id,
                        status_message_id,
                        sent_count,
                        fail_count,
                        total_users,
                    )
                    last_progress_at = loop.time()

            if inactive_tg_ids:
                await db.mark_users_inactive_async(inactive_tg_ids)
                inactive_tg_ids.clear()

            await db.finish_broadcast_job_async(
                job_id=job_id,
                status="COMPLETED",
                last_user_id=last_user_id,
                sent_count=sent_count,
                fail_count=fail_count,
            )
            logger.info(
                "Broadcast job %s selesai: sent=%s fail=%s total=%s",
                job_id,
                sent_count,
                fail_count,
                total_users,
            )
            await self._send_final_report(admin_id, sent_count, fail_count, total_users)
        except asyncio.CancelledError:
            if job_loaded:
                try:
                    await self._flush_checkpoint(
                        job_id,
                        last_user_id,
                        sent_count,
                        fail_count,
                        inactive_tg_ids,
                    )
                except Exception:
                    logger.warning(
                        "Gagal menyimpan checkpoint broadcast saat shutdown (job_id=%s)",
                        job_id,
                    )
            raise
        except Exception:
            logger.exception("Broadcast job %s gagal dengan error tak terduga", job_id)
            if job_loaded:
                try:
                    await self._flush_checkpoint(
                        job_id,
                        last_user_id,
                        sent_count,
                        fail_count,
                        inactive_tg_ids,
                    )
                except Exception:
                    logger.warning(
                        "Gagal menyimpan checkpoint broadcast setelah error (job_id=%s)",
                        job_id,
                    )
                if admin_id is not None:
                    await self._send_error_report(
                        admin_id,
                        job_id,
                        sent_count,
                        fail_count,
                        total_users,
                    )
        finally:
            if self._active_job_id == job_id:
                self._active_job_id = None
