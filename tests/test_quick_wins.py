import os
import sqlite3
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import bot
import config
import database as db
from telegram import InlineKeyboardMarkup
from telegram.request import HTTPXRequest


class TestDatabaseIndexes(unittest.TestCase):
    def test_init_db_creates_paykita_and_pending_status_indexes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "test_orders.db")
            with patch.object(config, "DB_PATH", db_path):
                db.init_db()
                conn = sqlite3.connect(db_path)
                try:
                    rows = conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='orders'"
                    ).fetchall()
                    index_names = {row[0] for row in rows}
                finally:
                    conn.close()

        self.assertIn("idx_orders_paykita", index_names)
        self.assertIn("idx_orders_pending_status", index_names)


class TestMenuPhotoCacheAndStartLatency(unittest.IsolatedAsyncioTestCase):
    async def test_send_menu_photo_preserves_file_id_when_effect_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            img_path = os.path.join(tmpdir, "menu.png")
            raw_bytes = b"fake-png-bytes"
            with open(img_path, "wb") as f:
                f.write(raw_bytes)
            mtime = os.path.getmtime(img_path)

            saved_cache = dict(bot._menu_photo_cache)
            try:
                bot._menu_photo_cache["mtime"] = mtime
                bot._menu_photo_cache["bytes"] = raw_bytes
                bot._menu_photo_cache["file_id"] = "cached_file_id_123"

                calls: list[dict] = []

                async def fake_reply_photo(**kwargs):
                    calls.append(dict(kwargs))
                    if "message_effect_id" in kwargs:
                        raise Exception("Bad Request: message_effect_id is invalid")
                    return SimpleNamespace(
                        photo=[SimpleNamespace(file_id="cached_file_id_123")]
                    )

                msg = SimpleNamespace(reply_photo=AsyncMock(side_effect=fake_reply_photo))
                markup = InlineKeyboardMarkup([])

                with patch.object(bot, "MENU_IMAGE_PATH", img_path):
                    ok = await bot._send_menu_photo(
                        msg,
                        text="Hello",
                        reply_markup=markup,
                        chat_id=12345,
                        effect_id=bot.EFFECT_FIRE,
                    )

                self.assertTrue(ok)
                self.assertEqual(len(calls), 2)
                self.assertEqual(calls[0]["photo"], "cached_file_id_123")
                self.assertEqual(calls[0]["message_effect_id"], bot.EFFECT_FIRE)
                self.assertEqual(calls[1]["photo"], "cached_file_id_123")
                self.assertNotIn("message_effect_id", calls[1])
                self.assertEqual(bot._menu_photo_cache["file_id"], "cached_file_id_123")
            finally:
                bot._menu_photo_cache.clear()
                bot._menu_photo_cache.update(saved_cache)

    async def test_cmd_start_does_not_send_typing_chat_action(self) -> None:
        user = SimpleNamespace(id=999999, username="tester", full_name="Test User")
        message = SimpleNamespace(reply_text=AsyncMock())
        update = SimpleNamespace(
            effective_user=user,
            effective_chat=SimpleNamespace(id=999999),
            message=message,
        )
        bot_mock = SimpleNamespace(send_chat_action=AsyncMock())
        context = SimpleNamespace(bot=bot_mock, user_data={})

        with (
            patch.object(bot.db, "upsert_user_async", AsyncMock()),
            patch.object(bot, "_clear_reply_keyboard", AsyncMock()),
            patch.object(bot, "_build_main_menu_keyboard", return_value=InlineKeyboardMarkup([])),
            patch.object(bot, "_build_main_menu_text", return_value="Menu"),
            patch.object(bot, "_send_menu_photo", AsyncMock(return_value=True)),
        ):
            await bot.cmd_start(update, context)

        bot_mock.send_chat_action.assert_not_called()


class TestCreateApplicationConfig(unittest.TestCase):
    def test_create_application_enables_concurrent_updates_and_httpx_pool(self) -> None:
        prev_app = bot._app
        try:
            app = bot.create_application()
            # PTB 22+ sets concurrent_updates=1 by default, and 256 when concurrent_updates(True)
            self.assertGreater(app.concurrent_updates, 1)
            self.assertIsInstance(app.bot.request, HTTPXRequest)
            client_kwargs = app.bot.request._client_kwargs
            self.assertEqual(client_kwargs["limits"].max_connections, 32)
            self.assertEqual(client_kwargs["timeout"].pool, 10.0)
            self.assertEqual(client_kwargs["timeout"].connect, 10.0)
            self.assertEqual(client_kwargs["timeout"].read, 20.0)
            self.assertEqual(client_kwargs["timeout"].write, 20.0)
        finally:
            bot._app = prev_app


if __name__ == "__main__":
    unittest.main()
