"""
Тесты платёжной логики: подпись Robokassa, сборка ссылки и работа с датами.
Запуск: python -m pytest -q
"""

import hashlib
from datetime import datetime, timedelta, timezone

import pytest

import bot
from bot import (
    format_expires_at,
    generate_payment_link_manual,
    is_subscription_active,
    utc_now,
    verify_payment_signature,
    _make_recurring_signature,
    _to_utc_naive,
)


@pytest.fixture(autouse=True)
def robokassa_creds(monkeypatch):
    """Фиксированные учётки, чтобы подписи были детерминированными."""
    monkeypatch.setattr(bot, "ROBOKASSA_MERCHANT_LOGIN", "test_shop")
    monkeypatch.setattr(bot, "ROBOKASSA_PASSWORD_1", "pass1")
    monkeypatch.setattr(bot, "ROBOKASSA_PASSWORD_2", "pass2")
    monkeypatch.setattr(bot, "ROBOKASSA_TEST_MODE", False)


# --- Подпись уведомления об оплате -------------------------------------------------

def _expected_result_signature(out_sum: str, inv_id: str, user_id: str) -> str:
    raw = f"{out_sum}:{inv_id}:pass2:Shp_interface=link:Shp_user_id={user_id}"
    return hashlib.md5(raw.encode()).hexdigest()


def test_valid_signature_accepted():
    sig = _expected_result_signature("20000.000000", "42", "777")
    assert verify_payment_signature("20000.000000", "42", sig, "777") is True


def test_signature_case_insensitive():
    """Robokassa присылает подпись в верхнем регистре."""
    sig = _expected_result_signature("20000.000000", "42", "777").upper()
    assert verify_payment_signature("20000.000000", "42", sig, "777") is True


def test_tampered_amount_rejected():
    """Подмена суммы в колбэке не должна проходить проверку."""
    sig = _expected_result_signature("20000.000000", "42", "777")
    assert verify_payment_signature("1.000000", "42", sig, "777") is False


def test_foreign_user_id_rejected():
    """Чужой Shp_user_id не должен открывать доступ."""
    sig = _expected_result_signature("20000.000000", "42", "777")
    assert verify_payment_signature("20000.000000", "42", sig, "999") is False


def test_garbage_signature_rejected():
    assert verify_payment_signature("20000.000000", "42", "deadbeef", "777") is False


# --- Ссылка на оплату --------------------------------------------------------------

def test_payment_link_signature_matches_docs():
    link = generate_payment_link_manual(
        inv_id=42,
        out_sum=20000,
        description="Подписка",
        user_id=777,
        recurring=True,
    )
    expected = hashlib.md5(
        b"test_shop:20000.000000:42:pass1:Shp_interface=link:Shp_user_id=777"
    ).hexdigest()

    assert f"SignatureValue={expected}" in link
    assert "Recurring=true" in link
    assert "IsTest=1" not in link  # боевой режим


def test_payment_link_marks_test_mode(monkeypatch):
    monkeypatch.setattr(bot, "ROBOKASSA_TEST_MODE", True)
    link = generate_payment_link_manual(
        inv_id=1, out_sum=1, description="x", user_id=2
    )
    assert "IsTest=1" in link


def test_recurring_signature_sorts_shp_params():
    """Robokassa требует Shp-параметры в алфавитном порядке."""
    sig = _make_recurring_signature(
        "test_shop",
        "20000.000000",
        42,
        "pass1",
        shp={"Shp_user_id": "777", "Shp_interface": "link"},
    )
    expected = hashlib.md5(
        b"test_shop:20000.000000:42:pass1:Shp_interface=link:Shp_user_id=777"
    ).hexdigest()
    assert sig == expected


# --- Даты и активность подписки ----------------------------------------------------

def test_subscription_active_and_expired():
    assert is_subscription_active({"expires_at": utc_now() + timedelta(days=1)}) is True
    assert is_subscription_active({"expires_at": utc_now() - timedelta(minutes=1)}) is False
    assert is_subscription_active(None) is False
    assert is_subscription_active({}) is False


def test_activity_check_ignores_container_timezone():
    """
    В БД лежит наивный UTC. Проверка активности не должна зависеть от того,
    в какой зоне живёт контейнер, — раньше сравнение шло с datetime.now().
    """
    almost_expired = utc_now() + timedelta(hours=2)
    assert is_subscription_active({"expires_at": almost_expired}) is True

    just_expired = utc_now() - timedelta(hours=2)
    assert is_subscription_active({"expires_at": just_expired}) is False


def test_expires_at_shown_in_almaty_time():
    """Пользователю показываем Алматы (UTC+5), а не сырой UTC из базы."""
    stored_utc = datetime(2026, 3, 1, 10, 0, 0)  # наивный UTC, как в БД
    assert format_expires_at(stored_utc) == "01.03.2026 15:00"


def test_aware_datetime_normalised_to_utc():
    aware = datetime(2026, 3, 1, 10, 0, 0, tzinfo=timezone.utc)
    assert _to_utc_naive(aware) == datetime(2026, 3, 1, 10, 0, 0)
    assert _to_utc_naive(None) is None
