"""Offline character-value checks for the UTF-8 FETCH decoder."""

from __future__ import annotations

import unittest

from pycubrid.exceptions import DataError
from pycubrid.packet import PacketReader


class FetchTextDecodingTests(unittest.TestCase):
    def test_utf8_preserves_multibyte_values_and_removes_one_trailing_nul(self) -> None:
        for payload, expected in (
            (b"", ""),
            (b"\x00", ""),
            (b"a\x00\x00", "a\x00"),
            ("çağ🙂".encode() + b"\x00", "çağ🙂"),
        ):
            with self.subTest(payload=payload):
                reader = PacketReader(payload + b"z")
                self.assertEqual(reader._parse_text_value(len(payload)), expected)
                self.assertEqual(reader.mark(), len(payload))
                self.assertEqual(reader._parse_text_value(1), "z")

    def test_invalid_utf8_reports_the_byte_offset(self) -> None:
        reader = PacketReader(b"a\xff\x00")
        with self.assertRaisesRegex(DataError, r"invalid byte at offset 1"):
            reader._parse_text_value(3)

    def test_euc_kr_still_decodes_filler_and_jamo_separately(self) -> None:
        payload = b"\xa4\xd4\xa4\xa1\x00"
        reader = PacketReader(payload, encoding="euc_kr")
        self.assertEqual(reader._parse_text_value(len(payload)), "\u3164\u3131")
