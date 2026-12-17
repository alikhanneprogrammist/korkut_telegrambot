"""
Простой FastAPI-вебхук для приема Result URL от Robokassa.
- Проверяет MD5-подпись (Пароль #2)
- Идемпотентно сохраняет платёж
- Продлевает/активирует подписку (pending-инвойсы поддерживаются)
- Отправляет пользователю ссылку на канал

Запуск (пример):
    uvicorn webhook:app --host 0.0.0.0 --port 8000
Result URL в кабинете Robokassa:
    https://<ваш-домен>/robokassa/result
Метод: POST
"""

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Dict

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import PlainTextResponse
from dotenv import load_dotenv
from telegram import Bot

from config import (
    TELEGRAM_TOKEN,
    DATABASE_URL,
    ROBOKASSA_TEST_MODE,
    RENEWAL_PERIOD_DAYS,
    RECURRING_LEAD_DAYS,
)
from bot import (
    verify_payment_signature,
    T,
    TEXT_OVERRIDES,
    MEDIA_OVERRIDES,
    send_block,
    build_after_payment_keyboard,
    LINK_TTL_SECONDS,
    utc_now,
)
from database import Database

load_dotenv()

logger = logging.getLogger(__name__)
logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)

if not TELEGRAM_TOKEN:
    raise RuntimeError("TELEGRAM_TOKEN не задан (проверьте .env)")
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL не задан (проверьте .env)")

db = Database(DATABASE_URL)
db.init_database()


def reload_overrides():
    """
    Перечитать тексты и фото из БД. Вебхук — отдельный процесс, и правки из
    /edittexts в процессе бота сюда сами не доходят.
    """
    texts = db.get_all_texts()
    media = db.get_all_media()
    TEXT_OVERRIDES.clear()
    TEXT_OVERRIDES.update(texts)
    MEDIA_OVERRIDES.clear()
    MEDIA_OVERRIDES.update(media)


reload_overrides()

bot = Bot(token=TELEGRAM_TOKEN)


@asynccontextmanager
async def lifespan(_: FastAPI):
    mode = "ТЕСТОВЫЙ" if ROBOKASSA_TEST_MODE else "БОЕВОЙ"
    logger.info("🚀 Robokassa webhook запущен (%s)", mode)
    yield


app = FastAPI(title="Robokassa Webhook", version="1.0.0", lifespan=lifespan)


def _ensure_utc(dt: datetime) -> datetime:
    """
    Приводит datetime к наивному UTC — в том же виде, в каком он лежит в БД
    (колонки TIMESTAMP без часового пояса).
    """
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def _form_to_dict(form_data) -> Dict[str, str]:
    """Приводим starlette.datastructures.FormData к обычному dict."""
    return {k: v for k, v in form_data.items()}


@app.get("/health", response_class=PlainTextResponse)
async def health():
    return "ok"


@app.post("/robokassa/result", response_class=PlainTextResponse)
async def robokassa_result(request: Request):
    """
    Обработка Result URL от Robokassa.
    Требуемые поля: OutSum, InvId, SignatureValue, Shp_user_id, Shp_interface.
    """
    form = await request.form()
    payload = _form_to_dict(form)

    required = ["OutSum", "InvId", "SignatureValue", "Shp_user_id", "Shp_interface"]
    missing = [k for k in required if k not in payload]
    if missing:
        logger.warning("Нет обязательных полей: %s", missing)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"missing fields: {', '.join(missing)}",
        )

    if payload.get("Shp_interface") != "link":
        logger.warning("Некорректный Shp_interface: %s", payload.get("Shp_interface"))
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="bad Shp_interface",
        )

    out_sum = payload["OutSum"]
    inv_id = payload["InvId"]
    user_id = payload["Shp_user_id"]
    signature = payload["SignatureValue"]

    if not verify_payment_signature(out_sum, inv_id, signature, user_id):
        logger.warning(
            "Неверная подпись: inv_id=%s user_id=%s signature=%s",
            inv_id,
            user_id,
            signature,
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="bad signature",
        )

    try:
        amount_float = float(str(out_sum).replace(",", "."))
    except ValueError:
        amount_float = 0.0

    try:
        inv_id_int = int(inv_id)
        user_id_int = int(user_id)
    except ValueError:
        logger.warning("Некорректные числовые поля: inv_id=%s user_id=%s", inv_id, user_id)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="bad numeric fields",
        )

    # Идемпотентность: запись платежа идёт ПЕРВОЙ и служит блокировкой.
    # Robokassa ретраит Result URL, и раньше два колбэка успевали пройти
    # проверку "платежа ещё нет" до записи — подписка продлевалась дважды.
    claimed = db.claim_payment(
        user_id=user_id_int,
        amount=amount_float,
        currency="KZT",
        inv_id=inv_id_int,
        raw_payload=payload,
    )
    if not claimed:
        logger.info(
            "Duplicate ResultURL ignored (payment already claimed): user=%s inv_id=%s",
            user_id,
            inv_id,
        )
        return PlainTextResponse(content=f"OK{inv_id}")

    period_days = RENEWAL_PERIOD_DAYS or 30
    recurring_lead_days = RECURRING_LEAD_DAYS or 1
    now_dt = utc_now()

    existing = db.get_subscription(user_id_int)

    # Продлеваем от max(expires_at, now)
    if existing and existing.get("expires_at"):
        existing_expires = _ensure_utc(existing["expires_at"])
        base_dt = existing_expires if existing_expires > now_dt else now_dt
    else:
        base_dt = now_dt

    new_expires_at = base_dt + timedelta(days=period_days)
    new_next_charge_at = new_expires_at - timedelta(days=recurring_lead_days)

    # Якорь: первый успешный inv_id фиксируем, дальше не меняем
    anchor_inv_id = existing.get("anchor_inv_id") if existing else None
    if not anchor_inv_id:
        anchor_inv_id = inv_id_int

    is_confirmed_pending = (
        existing
        and existing.get("pending_inv_id")
        and int(existing["pending_inv_id"]) == inv_id_int
    )

    # Подтверждённый recurring pending
    if is_confirmed_pending:
        db.clear_pending_charge(user_id_int)
        db.renew_subscription(
            user_id=user_id_int,
            expires_at=new_expires_at,
            next_charge_at=new_next_charge_at,
            anchor_inv_id=anchor_inv_id,
        )
        logger.info(
            "Pending recurring confirmed: user=%s inv_id=%s new_expires_at=%s",
            user_id,
            inv_id,
            new_expires_at,
        )
    else:
        # Обычный первый / ручной / не-pending платёж
        if existing:
            # Если у пользователя завис старый pending, а он оплатил вручную —
            # очищаем pending, чтобы логика не залипла.
            if existing.get("pending_inv_id"):
                db.clear_pending_charge(user_id_int)

            db.renew_subscription(
                user_id=user_id_int,
                expires_at=new_expires_at,
                next_charge_at=new_next_charge_at,
                anchor_inv_id=anchor_inv_id,
            )
            logger.info(
                "Manual/initial payment applied to existing subscription: user=%s inv_id=%s new_expires_at=%s",
                user_id,
                inv_id,
                new_expires_at,
            )
        else:
            db.add_subscription(
                user_id=user_id_int,
                username=f"user_{user_id}",
                expires_at=new_expires_at,
                payment_amount=amount_float,
                anchor_inv_id=anchor_inv_id,
                next_charge_at=new_next_charge_at,
            )
            logger.info(
                "New subscription created from payment: user=%s inv_id=%s new_expires_at=%s",
                user_id,
                inv_id,
                new_expires_at,
            )

    # Платёж уже записан выше (claim_payment), повторная вставка не нужна.

    # Оплата пришла — снимаем напоминания воронки, чтобы они не догнали клиента.
    db.cancel_jobs(user_id_int, "retarget_")

    # Отправляем пользователю ссылку на канал и управление автоплатежом
    try:
        try:
            reload_overrides()
        except Exception as e:
            logger.warning("Не удалось перечитать тексты/фото, используем прежние: %s", e)
        messages = await send_block(
            bot,
            user_id_int,
            "after_payment",
            T("after_payment"),
            build_after_payment_keyboard(),
        )
        # Удаление ставим в общую очередь задач: процесс бота выполнит его даже,
        # если контейнер перезапустится (asyncio-таймер этого не переживал).
        # kind несёт message_id, чтобы несколько удалений для одного пользователя
        # не вытесняли друг друга по уникальному индексу (kind, user_id).
        for msg in messages:
            db.schedule_job(
                kind=f"del_msg:{msg.message_id}",
                user_id=user_id_int,
                run_at=utc_now() + timedelta(seconds=LINK_TTL_SECONDS),
                payload={"chat_id": user_id_int, "message_id": msg.message_id},
            )
    except Exception as e:
        logger.warning("Не удалось отправить сообщение пользователю %s: %s", user_id, e)

    logger.info("Оплата подтверждена: user=%s inv_id=%s", user_id, inv_id)
    return PlainTextResponse(content=f"OK{inv_id}")