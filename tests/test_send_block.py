"""
Тесты отправки блока воронки с фото: подпись, длинный текст, убранное фото.
Запуск: python -m pytest -q
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

import bot


@pytest.fixture
def fake_bot():
    b = MagicMock()
    b.send_message = AsyncMock(side_effect=lambda **kw: MagicMock(message_id=1))
    b.send_photo = AsyncMock(side_effect=lambda **kw: MagicMock(message_id=2))
    return b


@pytest.fixture(autouse=True)
def clean_media(monkeypatch):
    monkeypatch.setattr(bot, "MEDIA_OVERRIDES", {})


def run(coro):
    return asyncio.run(coro)


def test_no_photo_sends_text(fake_bot):
    msgs = run(bot.send_block(fake_bot, 1, "story2", "привет", "kb"))
    assert len(msgs) == 1
    fake_bot.send_photo.assert_not_called()
    fake_bot.send_message.assert_awaited_once_with(chat_id=1, text="привет", reply_markup="kb")


def test_photo_with_short_caption(fake_bot):
    bot.MEDIA_OVERRIDES["story2"] = "FILE_ID"
    msgs = run(bot.send_block(fake_bot, 1, "story2", "привет", "kb"))
    assert len(msgs) == 1
    fake_bot.send_message.assert_not_called()
    fake_bot.send_photo.assert_awaited_once_with(
        chat_id=1, photo="FILE_ID", caption="привет", reply_markup="kb"
    )


def test_photo_with_long_text_splits(fake_bot):
    bot.MEDIA_OVERRIDES["story2"] = "FILE_ID"
    text = "x" * (bot.CAPTION_LIMIT + 1)
    msgs = run(bot.send_block(fake_bot, 1, "story2", text, "kb"))
    assert len(msgs) == 2
    fake_bot.send_photo.assert_awaited_once_with(
        chat_id=1, photo="FILE_ID", caption=None, reply_markup=None
    )
    fake_bot.send_message.assert_awaited_once_with(chat_id=1, text=text, reply_markup="kb")


def test_removed_default_photo_sends_text(fake_bot, tmp_path, monkeypatch):
    img = tmp_path / "start.jpeg"
    img.write_bytes(b"jpeg")
    monkeypatch.setattr(bot, "DEFAULT_MEDIA", {"start": img})
    bot.MEDIA_OVERRIDES["start"] = ""
    run(bot.send_block(fake_bot, 1, "start", "привет", None))
    fake_bot.send_photo.assert_not_called()
    fake_bot.send_message.assert_awaited_once()


def test_default_photo_file_used(fake_bot, tmp_path, monkeypatch):
    img = tmp_path / "start.jpeg"
    img.write_bytes(b"jpeg")
    monkeypatch.setattr(bot, "DEFAULT_MEDIA", {"start": img})
    run(bot.send_block(fake_bot, 1, "start", "привет", None))
    fake_bot.send_photo.assert_awaited_once()
    fake_bot.send_message.assert_not_called()
