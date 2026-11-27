import asyncio
import io
import unittest
from unittest.mock import patch

import bot


class TestImageOffload(unittest.IsolatedAsyncioTestCase):
    async def test_generate_qris_image_async_uses_to_thread(self) -> None:
        calls: list[tuple[object, tuple, dict]] = []
        orig_to_thread = asyncio.to_thread

        async def spy_to_thread(func, /, *args, **kwargs):
            calls.append((func, args, kwargs))
            return await orig_to_thread(func, *args, **kwargs)

        qris_payload = "00020101021126300014ID.CO.QRIS.WWW"
        with patch.object(bot.asyncio, "to_thread", side_effect=spy_to_thread):
            bio = await bot.generate_qris_image_async(qris_payload)

        self.assertEqual(len(calls), 1)
        self.assertIs(calls[0][0], bot.generate_qris_image)
        self.assertIsInstance(bio, io.BytesIO)
        self.assertEqual(bio.name, "QRIS.png")
        data = bio.getvalue()
        self.assertGreater(len(data), 0)
        self.assertTrue(data.startswith(b"\x89PNG\r\n\x1a\n"))

    async def test_generate_invoice_image_async_caches_base_template_and_uses_to_thread(self) -> None:
        prev_template = bot._INVOICE_BASE_TEMPLATE
        orig_to_thread = asyncio.to_thread
        calls: list[tuple[object, tuple, dict]] = []

        async def spy_to_thread(func, /, *args, **kwargs):
            calls.append((func, args, kwargs))
            return await orig_to_thread(func, *args, **kwargs)

        try:
            bot._INVOICE_BASE_TEMPLATE = None
            with patch.object(bot.asyncio, "to_thread", side_effect=spy_to_thread):
                bio1 = await bot.generate_invoice_image_async(
                    order_ref="ORD-001",
                    product_name="Produk Demo",
                    qty=1,
                    total_amount=25000,
                    buyer_name="@u***r",
                    waktu_str="2026-11-27 15:00:00 WIB",
                )

                self.assertIsNotNone(bot._INVOICE_BASE_TEMPLATE)
                self.assertIsInstance(bio1, io.BytesIO)
                self.assertEqual(bio1.name, "invoice.jpg")
                data1 = bio1.getvalue()
                self.assertGreater(len(data1), 1000)
                self.assertTrue(data1.startswith(b"\xff\xd8\xff"))

                with patch.object(
                    bot.ImageFilter,
                    "GaussianBlur",
                    side_effect=AssertionError("GaussianBlur called twice!"),
                ):
                    bio2 = await bot.generate_invoice_image_async(
                        order_ref="ORD-002",
                        product_name="Produk Kedua",
                        qty=2,
                        total_amount=50000,
                        buyer_name="@a***b",
                        waktu_str="2026-11-27 15:05:00 WIB",
                    )

                self.assertEqual(len(calls), 2)
                self.assertIs(calls[0][0], bot.generate_invoice_image)
                self.assertIs(calls[1][0], bot.generate_invoice_image)
                self.assertEqual(bio2.name, "invoice.jpg")
                data2 = bio2.getvalue()
                self.assertGreater(len(data2), 1000)
                self.assertTrue(data2.startswith(b"\xff\xd8\xff"))
                self.assertNotEqual(data1, data2)
        finally:
            bot._INVOICE_BASE_TEMPLATE = prev_template


if __name__ == "__main__":
    unittest.main()
