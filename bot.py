"""
Telegram бот для приёма платежей через Robokassa.
Воронка продаж для закрытого канала Korkut Ipoteka.

Платёжные ссылки и рекуррентные списания собираются вручную по документации
Robokassa (хост auth.robokassa.kz), сторонний SDK не используется.
"""

import logging
import hashlib
import urllib.parse
from datetime import datetime, timedelta, timezone, time as dt_time
from pathlib import Path
from typing import Optional, Tuple

from dotenv import load_dotenv
import pytz
import httpx

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, Message
from telegram.error import Conflict, NetworkError, RetryAfter, TimedOut
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    CallbackQueryHandler,
    MessageHandler,
    ContextTypes,
    ChatJoinRequestHandler,
    filters,
)

from database import Database
from config import (
    TELEGRAM_TOKEN,
    CHANNEL_ID,
    CHANNEL_LINK,
    ADMIN_ID,
    ADMIN_IDS,
    DATABASE_URL,
    ROBOKASSA_MERCHANT_LOGIN,
    ROBOKASSA_PASSWORD_1,
    ROBOKASSA_PASSWORD_2,
    ROBOKASSA_TEST_MODE,
    SUBSCRIPTION_PRICE,
    RENEWAL_PERIOD_DAYS,
    RECURRING_LEAD_DAYS,
    RECURRING_RETRY_DAYS,
    RECURRING_MAX_FAILURES,
)

# Ссылка на договор оферты
OFFER_AGREEMENT_URL = "https://drive.google.com/file/d/1Y86DaO-KKsDoAiwPEXU-dHuDht8X13tM/view"

# Ссылка на политику конфиденциальности
PRIVACY_POLICY_URL = "https://drive.google.com/file/d/1BuO7HQnGaJY__HiPV-CV_pj2JkA2dFTp/view?usp=drivesdk"

# Изображения для шагов воронки
BASE_DIR = Path(__file__).resolve().parent
WELCOME_IMAGE_PATH = BASE_DIR / "приветсвие.jpeg"
PROGRAM_IMAGE_PATH = BASE_DIR / "основная фото.jpeg"

# Сколько живёт сообщение со ссылкой на канал, прежде чем бот его удалит.
LINK_TTL_SECONDS = 300


class DropGetUpdatesFilter(logging.Filter):
    """Убирает шумные polling-логи Telegram getUpdates."""
    def filter(self, record: logging.LogRecord) -> bool:
        return "/getUpdates" not in record.getMessage()


logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("httpx").addFilter(DropGetUpdatesFilter())

ADMIN_SET = set(ADMIN_IDS or [])

# Переопределения текстов воронки, загруженные из bot_texts (БД) при старте
# и обновляемые через /edittexts. Если ключа здесь нет — используется
# DEFAULT_TEXTS.
TEXT_OVERRIDES: dict[str, str] = {}

DEFAULT_TEXTS = {
    "start": """Привет! Это Korkut ipoteka — закрытый канал для ипотечных брокеров и риелторов.

Если ты:
— боишься ошибиться в сделке
— не всегда уверен(а) в выборе банка
— теряешь время на поиск актуальных условий
— хочешь работать спокойно и уверенно""",

    "story2": """В ипотеке чаще всего ломает сделку не клиент, а:
— устаревшая информация
— неверная стратегия
— отсутствие поддержки в сложный момент.

Korkut ipoteka создан, чтобы ты не оставался(лась) с этим один на один.""",

    "story3": """Я — практикующий ипотечный брокер с 9-летним опытом.
Каждый день сопровождаю реальные сделки и вижу, где чаще всего теряют клиентов и деньги.

В Korkut ipoteka — только практика и то, что реально работает.""",

    "story4": """Что внутри канала Korkut ipoteka:

✔ актуальные ипотечные программы
✔ изменения по банкам без поиска по чатам
✔ разборы реальных кейсов
✔ помощь в сложных сделках

Это не обучение. Это рабочий инструмент.""",

    "story5": """Кейс из практики 👇
После отказа в двух банках клиент получил одобрение с лучшими условиями — за счёт правильной стратегии.

В канале Korkut ipoteka такие ситуации разбираются регулярно.""",

    "story6": """Одна ошибка в ипотеке может стоить десятков тысяч тенге и репутации.

💳 Подписка на Korkut ipoteka — {price} тг / месяц

Ты получаешь:
— актуальную информацию
— поддержку и разборы
— уверенность в каждой сделке""",

    "story7": """Можно дальше разбираться в ипотеке самостоятельно.
А можно быть в среде, где ответы уже есть.

Korkut ipoteka — про спокойную и уверенную работу.""",

    "want": """В ипотеке чаще всего ломает сделку не клиент, а:
— устаревшая информация
— неверная стратегия
— отсутствие поддержки в сложный момент.

Korkut ipoteka создан, чтобы ты не оставался(лась) с этим один на один.""",

    "questions": """С какими сложностями по ипотеке ты сейчас сталкиваешься?

Напиши одним сообщением — я подскажу, решается ли это внутри канала.""",

    "questions_reply": """Я — практикующий ипотечный брокер.
Каждый день сопровождаю реальные сделки и вижу, где чаще всего теряют клиентов и деньги.

В Korkut ipoteka — только практика и то, что реально работает.""",

    "details": """Что внутри канала Korkut ipoteka:

✔ актуальные ипотечные программы
✔ изменения по банкам без поиска по чатам
✔ разборы реальных кейсов
✔ помощь в сложных сделках

Это не обучение. Это рабочий инструмент.""",

    "offer_agreement": """💳 Подписка на канал Korkut Ipoteka
Стоимость — {price} ₸ / месяц
Автопродление каждый месяц
Отписаться можно в любой момент

Нажимая «Оплатить», я соглашаюсь на регулярные списания, на обработку персональных данных и принимаю условия публичной оферты:
""",

    "payment": """Одна ошибка в ипотеке может стоить десятков тысяч тенге и репутации.

💳 Подписка на Korkut ipoteka — {price} тг / месяц

Ты получаешь:
— актуальную информацию
— поддержку и разборы
— уверенность в каждой сделке
""",

    "after_payment": """Оплата прошла успешно ✅
Доступ к каналу Korkut ipoteka открыт.
Спасибо, что вы с нами!""",

    "retarget_24h": """Я — практикующий ипотечный брокер.
Каждый день сопровождаю реальные сделки и вижу, где чаще всего теряют клиентов и деньги.

В Korkut ipoteka — только практика и то, что реально работает.""",

    "retarget_48h": """Кейс из практики 👇
После отказа в двух банках клиент получил одобрение с лучшими условиями — за счёт правильной стратегии.

В канале Korkut ipoteka такие ситуации разбираются регулярно.""",

    "retarget_72h": """Можно дальше разбираться в ипотеке самостоятельно.
А можно быть в среде, где ответы уже есть.

Korkut ipoteka — про спокойную и уверенную работу.""",
}

# Ключи, которые форматируются через .format(price=...) — отредактированный
# текст обязан оставаться валидным для str.format (см. validate_text_update).
FORMATTED_TEXT_KEYS = {"story6", "offer_agreement"}


def T(key: str) -> str:
    """Текст с учётом переопределения из /edittexts, иначе — дефолт из кода."""
    return TEXT_OVERRIDES.get(key, DEFAULT_TEXTS[key])


# Фото блоков воронки: key -> file_id из Telegram, "" = фото у блока убрано.
# Загружается из bot_media при старте и меняется через /edittexts. Мутируется
# на месте (а не переприсваивается), потому что webhook.py импортирует объект.
MEDIA_OVERRIDES: dict[str, str] = {}

# Картинки по умолчанию, пока админ их не заменил или не убрал.
DEFAULT_MEDIA = {
    "start": WELCOME_IMAGE_PATH,
    "want": PROGRAM_IMAGE_PATH,
}

# Лимит подписи к фото в Telegram. Текст длиннее уходит отдельным сообщением.
CAPTION_LIMIT = 1024


def block_photo(key: str):
    """file_id или путь к файлу фото блока, либо None, если фото нет."""
    if key in MEDIA_OVERRIDES:
        return MEDIA_OVERRIDES[key] or None
    path = DEFAULT_MEDIA.get(key)
    if path is not None and path.exists():
        return path
    return None


async def send_block(bot, chat_id: int, key: str, text: str, reply_markup=None) -> list[Message]:
    """
    Отправить блок воронки: фото (если есть) + текст + кнопки.
    Возвращает все отправленные сообщения (их может быть два, если текст не
    влез в подпись) — чтобы вызывающий мог поставить их на удаление.
    """
    photo = block_photo(key)
    if photo is None:
        return [await bot.send_message(chat_id=chat_id, text=text, reply_markup=reply_markup)]

    caption_fits = len(text) <= CAPTION_LIMIT
    if isinstance(photo, Path):
        with photo.open("rb") as f:
            photo_msg = await bot.send_photo(
                chat_id=chat_id,
                photo=f,
                caption=text if caption_fits else None,
                reply_markup=reply_markup if caption_fits else None,
            )
    else:
        photo_msg = await bot.send_photo(
            chat_id=chat_id,
            photo=photo,
            caption=text if caption_fits else None,
            reply_markup=reply_markup if caption_fits else None,
        )
    if caption_fits:
        return [photo_msg]
    text_msg = await bot.send_message(chat_id=chat_id, text=text, reply_markup=reply_markup)
    return [photo_msg, text_msg]


def validate_text_update(key: str, text: str) -> Tuple[bool, Optional[str]]:
    """Проверка нового текста перед сохранением. Возвращает (ok, ошибка)."""
    if not text or not text.strip():
        return False, "текст не может быть пустым."
    if key in FORMATTED_TEXT_KEYS:
        try:
            text.format(price=0)
        except (KeyError, IndexError, ValueError):
            return False, "в тексте есть `{...}`, которые бот не понимает — поправьте скобки и отправьте заново."
    return True, None


# Единая конвенция времени:
# в БД колонки TIMESTAMP без tz, и хранится там ВСЕГДА наивный UTC.
# Все сравнения делаем в наивном UTC (не зависит от TZ контейнера),
# а пользователю показываем время, переведённое в TIMEZONE (Алматы).
def utc_now() -> datetime:
    """Текущее время как наивный UTC — в том же виде, в каком лежит в БД."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _to_utc_naive(dt: Optional[datetime]) -> Optional[datetime]:
    """Привести значение из БД к наивному UTC для безопасных сравнений."""
    if dt is None:
        return None
    if getattr(dt, "tzinfo", None):
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def is_subscription_active(subscription: Optional[dict]) -> bool:
    """Проверка активности подписки."""
    if not subscription:
        return False
    expires_at = _to_utc_naive(subscription.get("expires_at"))
    if not expires_at:
        return False
    return expires_at > utc_now()


def format_expires_at(expires_at: datetime) -> str:
    """Дата истечения подписки в часовом поясе пользователя (Алматы)."""
    expires_at = _to_utc_naive(expires_at)
    local = pytz.utc.localize(expires_at).astimezone(TIMEZONE)
    return local.strftime('%d.%m.%Y %H:%M')


def almaty_to_utc_naive(local_dt: datetime) -> datetime:
    """Наивное локальное время (Алматы) → наивный UTC, как хранится в БД."""
    return TIMEZONE.localize(local_dt).astimezone(pytz.utc).replace(tzinfo=None)


def describe_subscription(subscription: dict) -> str:
    """Человекочитаемый статус подписки."""
    expires_at = format_expires_at(subscription["expires_at"])
    if subscription.get("cancel_requested"):
        return (
            f"🔕 Автоплатеж отключён.\n"
            f"Доступ действует до: {expires_at}.\n"
            "После этой даты подписка не продлится автоматически."
        )
    return (
        f"✅ Подписка активна до: {expires_at}.\n"
        "Автопродление включено."
    )


def schedule_message_deletion(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    message_id: int,
    delay_seconds: int = LINK_TTL_SECONDS,
):
    """
    Поставить задачу на удаление сообщения со ссылкой.
    Задача живёт в БД, а не в памяти, поэтому переживает рестарт контейнера.
    """
    db.schedule_job(
        kind=f"del_msg:{message_id}",
        user_id=chat_id,
        run_at=utc_now() + timedelta(seconds=delay_seconds),
        payload={"chat_id": chat_id, "message_id": message_id},
    )


async def reply_with_cleanup(
    message_obj,
    context: ContextTypes.DEFAULT_TYPE,
    text: str,
    reply_markup=None,
    delete_after: int = LINK_TTL_SECONDS,
):
    msg = await message_obj.reply_text(text, reply_markup=reply_markup)
    schedule_message_deletion(context, msg.chat_id, msg.message_id, delete_after)
    return msg


async def bot_send_with_cleanup(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    text: str,
    reply_markup=None,
    delete_after: int = LINK_TTL_SECONDS,
):
    msg = await context.bot.send_message(chat_id=chat_id, text=text, reply_markup=reply_markup)
    schedule_message_deletion(context, chat_id, msg.message_id, delete_after)
    return msg


def generate_payment_link_manual(
    inv_id: int,
    out_sum: float,
    description: str,
    user_id: int,
    *,
    recurring: bool = False,
    previous_inv_id: Optional[int] = None,
) -> str:
    """
    Ручное создание ссылки на оплату (KZ хост).
    Формат подписи: MerchantLogin:OutSum:InvId:Password1:Shp_interface=link:Shp_user_id=value
    recurring=True добавляет флаг Recurring, previous_inv_id пробрасывает PreviousInvoiceID.
    """
    out_sum_str = f"{float(out_sum):.6f}"
    shp_interface = "Shp_interface=link"
    shp_user_id = f"Shp_user_id={user_id}"
    signature_string = (
        f"{ROBOKASSA_MERCHANT_LOGIN}:{out_sum_str}:{inv_id}:"
        f"{ROBOKASSA_PASSWORD_1}:{shp_interface}:{shp_user_id}"
    )
    signature = hashlib.md5(signature_string.encode()).hexdigest()

    enc_description = urllib.parse.quote_plus(description)
    base_url = "https://auth.robokassa.kz/Merchant/Index.aspx"

    params = [
        f"MerchantLogin={ROBOKASSA_MERCHANT_LOGIN}",
        f"OutSum={out_sum_str}",
        f"InvId={inv_id}",
        f"Description={enc_description}",
        f"SignatureValue={signature}",
        "Culture=ru",
        "Encoding=utf-8",
        "Shp_interface=link",
        f"Shp_user_id={user_id}",
    ]
    if recurring:
        params.append("Recurring=true")
        if previous_inv_id is not None:
            params.append(f"PreviousInvoiceID={previous_inv_id}")
    if ROBOKASSA_TEST_MODE:
        params.append("IsTest=1")

    return f"{base_url}?{'&'.join(params)}"


def verify_payment_signature(out_sum: str, inv_id: str, signature: str, user_id: str) -> bool:
    """Проверка подписи от Robokassa при уведомлении об оплате."""
    shp_interface = "Shp_interface=link"
    shp_user_id = f"Shp_user_id={user_id}"
    expected_string = (
        f"{out_sum}:{inv_id}:{ROBOKASSA_PASSWORD_2}:{shp_interface}:{shp_user_id}"
    )
    expected_signature = hashlib.md5(expected_string.encode()).hexdigest().upper()
    return signature.upper() == expected_signature


def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_SET or user_id == ADMIN_ID


def _md5(s: str) -> str:
    return hashlib.md5(s.encode("utf-8")).hexdigest()


def _make_recurring_signature(
    merchant: str,
    out_sum: str,
    inv_id: int,
    password1: str,
    shp: dict | None = None,
) -> str:
    base = f"{merchant}:{out_sum}:{inv_id}:{password1}"
    if shp:
        for k in sorted(shp.keys()):
            base += f":{k}={shp[k]}"
    return _md5(base)


async def send_start_block(message_obj, reply_markup):
    await send_block(message_obj.get_bot(), message_obj.chat_id, "start", T("start"), reply_markup)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    subscription = db.get_subscription(user.id)

    if is_subscription_active(subscription):
        expires_at = format_expires_at(subscription["expires_at"])
        keyboard = [
            [InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)],
            [InlineKeyboardButton("🚫 Отключить автоплатёж", callback_data="cancel_subscription")],
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        status_text = (
            f"🔕 Автоплатеж отключён.\n"
            f"Доступ действует до: {expires_at}\n\n"
            f"🔗 Ссылка на канал ниже 👇"
            if subscription.get("cancel_requested")
            else f"✅ У тебя есть активная подписка до {expires_at}\n\n"
                 f"🔗 Ссылка на канал ниже 👇"
        )

        await reply_with_cleanup(
            update.message,
            context,
            f"👋 Привет, {user.first_name}!\n\n{status_text}",
            reply_markup=reply_markup,
        )
        return

    db.update_user_state(user.id, user.username or user.first_name, "start")
    keyboard = [[InlineKeyboardButton("🔘 Это про меня", callback_data="funnel_story2")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await send_start_block(update.message, reply_markup)


async def funnel_story2(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "story2")

    keyboard = [[InlineKeyboardButton("✨ Хочу без ошибок", callback_data="funnel_story3")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await send_block(context.bot, query.message.chat_id, "story2", T("story2"), reply_markup)


async def funnel_story3(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "story3")

    keyboard = [[InlineKeyboardButton("👀 Интересно", callback_data="funnel_story4")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await send_block(context.bot, query.message.chat_id, "story3", T("story3"), reply_markup)


async def funnel_story4(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "story4")

    keyboard = [[InlineKeyboardButton("📥 Хочу доступ", callback_data="funnel_story5")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await send_block(context.bot, query.message.chat_id, "story4", T("story4"), reply_markup)


async def funnel_story5(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "story5")

    keyboard = [[InlineKeyboardButton("✅ Мне это нужно", callback_data="funnel_story6")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await send_block(context.bot, query.message.chat_id, "story5", T("story5"), reply_markup)


async def funnel_story6(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "story6")

    keyboard = [
        [InlineKeyboardButton("💳 Оплатить подписку", callback_data="funnel_offer_agreement")],
        [InlineKeyboardButton("➡️ Дальше", callback_data="funnel_story7")],
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await send_block(
        context.bot,
        query.message.chat_id,
        "story6",
        T("story6").format(price=SUBSCRIPTION_PRICE),
        reply_markup,
    )


async def funnel_story7(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "story7")

    keyboard = [[InlineKeyboardButton("🚀 Присоединиться сейчас", callback_data="funnel_offer_agreement")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await send_block(context.bot, query.message.chat_id, "story7", T("story7"), reply_markup)


async def funnel_want(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "want")

    keyboard = [[InlineKeyboardButton("👉 Подписка и доступ", callback_data="funnel_offer_agreement")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await send_block(context.bot, query.message.chat_id, "want", T("want"), reply_markup)


async def handle_user_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    # Хендлер срабатывает и на отредактированные сообщения, где update.message = None,
    # поэтому берём effective_message.
    message = update.effective_message
    if not user or not message or not message.text:
        logger.warning("Сообщение без текста или отправителя, update_id=%s", getattr(update, "update_id", None))
        return

    awaiting_key = context.user_data.get("awaiting_text_key")
    if awaiting_key and is_admin(user.id):
        ok, error = validate_text_update(awaiting_key, message.text)
        if not ok:
            await message.reply_text(f"❌ Текст не сохранён: {error}")
            return
        db.set_text(awaiting_key, message.text)
        TEXT_OVERRIDES[awaiting_key] = message.text
        context.user_data.pop("awaiting_text_key", None)
        await message.reply_text("✅ Текст обновлён.")
        return

    subscription = db.get_subscription(user.id)
    if is_subscription_active(subscription):
        keyboard = [
            [InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)],
            [InlineKeyboardButton("🚫 Отключить автоплатёж", callback_data="cancel_subscription")],
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await reply_with_cleanup(
            message,
            context,
            "У тебя есть активная подписка! Вот ссылка на канал 👇",
            reply_markup=reply_markup,
        )
        return

    db.save_user_question(user.id, message.text)
    db.update_user_state(user.id, user.username or user.first_name, "question_answered")

    keyboard = [
        [InlineKeyboardButton("Оформить подписку", callback_data="funnel_offer_agreement")],
        [InlineKeyboardButton("Узнать подробнее", callback_data="funnel_details")],
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await send_block(context.bot, message.chat_id, "questions_reply", T("questions_reply"), reply_markup)


async def send_payment_block(query, context: ContextTypes.DEFAULT_TYPE, text: str, key: str = "offer_agreement"):
    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "payment")

    inv_id = db.next_invoice_id()
    description = "Подписка на канал Korkut Ipoteka"

    try:
        payment_link = generate_payment_link_manual(
            inv_id=inv_id,
            out_sum=SUBSCRIPTION_PRICE,
            description=description,
            user_id=user.id,
            recurring=True,
        )

        keyboard = [
            [InlineKeyboardButton("💳 Оплатить", url=payment_link)],
            [InlineKeyboardButton("📄 Публичная оферта", url=OFFER_AGREEMENT_URL)],
            [InlineKeyboardButton("🔒 Политика конфиденциальности", url=PRIVACY_POLICY_URL)],
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)

        await send_block(context.bot, query.message.chat_id, key, text, reply_markup)

        schedule_retargeting(context, user.id)

    except Exception as e:
        logger.error("Ошибка при создании ссылки на оплату: %s", e)
        await query.message.reply_text(
            "❌ Произошла ошибка при создании ссылки на оплату.\n"
            "Попробуйте позже или обратитесь к администратору."
        )


async def funnel_offer_agreement(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    await send_payment_block(
        query,
        context,
        T("offer_agreement").format(price=SUBSCRIPTION_PRICE)
    )


async def funnel_confirm_offer(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer("✅ Оферта принята! Теперь вы можете оплатить подписку.")

    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "offer_confirmed")
    context.user_data["offer_confirmed"] = True

    await send_payment_block(
        query,
        context,
        T("offer_agreement").format(price=SUBSCRIPTION_PRICE)
    )


async def funnel_details(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "details")

    keyboard = [
        [InlineKeyboardButton("👉 Подписка и доступ", callback_data="funnel_offer_agreement")],
        [InlineKeyboardButton("Назад", callback_data="funnel_back_to_want")],
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await send_block(context.bot, query.message.chat_id, "details", T("details"), reply_markup)


async def funnel_back_to_want(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "want")

    keyboard = [
        [InlineKeyboardButton("👉 Подписка и доступ", callback_data="funnel_offer_agreement")],
        [InlineKeyboardButton("Узнать подробнее", callback_data="funnel_details")],
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await send_block(context.bot, query.message.chat_id, "want", T("want"), reply_markup)


async def funnel_payment(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    await send_payment_block(
        query,
        context,
        T("offer_agreement").format(price=SUBSCRIPTION_PRICE)
    )


async def funnel_doubt(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    user = query.from_user
    db.update_user_state(user.id, user.username or user.first_name, "doubt")

    keyboard = [
        [InlineKeyboardButton("Перейти к оформлению", callback_data="funnel_offer_agreement")],
        [InlineKeyboardButton("Узнать подробнее", callback_data="funnel_details")],
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await send_block(context.bot, query.message.chat_id, "details", T("details"), reply_markup)


# Шаги ретаргетинга: kind задачи -> (задержка, ключ текста, клавиатура)
RETARGET_STEPS = {
    "retarget_24h": timedelta(hours=24),
    "retarget_48h": timedelta(hours=48),
    "retarget_72h": timedelta(hours=72),
}


def schedule_retargeting(context: ContextTypes.DEFAULT_TYPE, user_id: int):
    """
    Запланировать напоминания 24/48/72ч.
    Задачи лежат в БД, поэтому переживают рестарт контейнера — раньше вся воронка
    ретаргетинга молча пропадала при каждом перезапуске.
    """
    now = utc_now()
    for kind, delay in RETARGET_STEPS.items():
        db.schedule_job(kind=kind, user_id=user_id, run_at=now + delay)
    logger.info("Запланирован ретаргетинг для пользователя %s", user_id)


def cancel_retargeting(context: ContextTypes.DEFAULT_TYPE, user_id: int):
    db.cancel_jobs(user_id, "retarget_")
    logger.info("Отменён ретаргетинг для пользователя %s", user_id)


def build_after_payment_keyboard(include_offer: bool = False) -> InlineKeyboardMarkup:
    keyboard = [
        [InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)],
        [InlineKeyboardButton("🚫 Отключить автоплатёж", callback_data="cancel_subscription")],
    ]
    if include_offer:
        keyboard.append([InlineKeyboardButton("📄 Публичная оферта", url=OFFER_AGREEMENT_URL)])
    return InlineKeyboardMarkup(keyboard)


def _retarget_keyboard(kind: str) -> InlineKeyboardMarkup:
    if kind == "retarget_48h":
        return InlineKeyboardMarkup([
            [InlineKeyboardButton("Да, вступить", callback_data="funnel_offer_agreement")],
            [InlineKeyboardButton("Сомневаюсь", callback_data="funnel_doubt")],
        ])
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("Оформить подписку", callback_data="funnel_offer_agreement")]
    ])


async def _run_retarget_step(context: ContextTypes.DEFAULT_TYPE, kind: str, user_id: int):
    """Отправить один шаг ретаргетинга, если человек так и не оформил подписку."""
    if is_subscription_active(db.get_subscription(user_id)):
        return

    try:
        await send_block(context.bot, user_id, kind, T(kind), _retarget_keyboard(kind))
        logger.info("Отправлено напоминание %s пользователю %s", kind, user_id)
    except Exception as e:
        logger.warning("Не удалось отправить напоминание %s пользователю %s: %s", kind, user_id, e)


async def process_scheduled_jobs(context: ContextTypes.DEFAULT_TYPE):
    """
    Воркер очереди отложенных задач из БД.
    Выполняет и ретаргетинг, и удаление сообщений со ссылками (в том числе те,
    что поставил процесс вебхука после успешной оплаты).
    """
    try:
        jobs = db.claim_due_jobs(utc_now())
    except Exception as e:
        logger.error("Не удалось получить отложенные задачи: %s", e)
        return

    for job in jobs:
        kind = job["kind"]
        user_id = job["user_id"]
        payload = job.get("payload") or {}

        try:
            if kind in RETARGET_STEPS:
                await _run_retarget_step(context, kind, user_id)
            elif kind.startswith("del_msg"):
                chat_id = payload.get("chat_id", user_id)
                message_id = payload.get("message_id")
                if message_id:
                    try:
                        await context.bot.delete_message(chat_id=chat_id, message_id=message_id)
                    except Exception as e:
                        logger.warning("Не удалось удалить сообщение %s:%s: %s", chat_id, message_id, e)
            else:
                logger.warning("Неизвестный тип отложенной задачи: %s", kind)
        except Exception as e:
            logger.exception("Ошибка при выполнении задачи %s для %s: %s", kind, user_id, e)


async def check_payment_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    inv_id = query.data.replace("check_payment_", "")

    await query.message.reply_text(
        f"🔍 Проверка оплаты заказа #{inv_id}\n\n"
        f"Если оплата прошла успешно, доступ откроется автоматически.\n\n"
        f"Если возникли проблемы, напишите администратору."
    )


async def confirm_payment(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user

    if not is_admin(user.id):
        await update.message.reply_text("❌ У вас нет доступа к этой команде")
        return

    args = context.args
    if len(args) < 2:
        await update.message.reply_text(
            "Использование: /confirm_payment <user_id> <inv_id>"
        )
        return

    try:
        target_user_id = int(args[0])
        inv_id = int(args[1])
    except ValueError:
        await update.message.reply_text("❌ Неверный формат параметров")
        return

    expires_at = utc_now() + timedelta(days=RENEWAL_PERIOD_DAYS)
    next_charge_at = expires_at - timedelta(days=RECURRING_LEAD_DAYS)

    db.add_subscription(
        user_id=target_user_id,
        username=f"user_{target_user_id}",
        expires_at=expires_at,
        payment_amount=SUBSCRIPTION_PRICE,
        anchor_inv_id=inv_id,
        next_charge_at=next_charge_at,
    )

    db.add_payment(
        user_id=target_user_id,
        amount=SUBSCRIPTION_PRICE,
        currency="KZT",
        invoice_payload=f"robokassa_{inv_id}",
        inv_id=inv_id,
    )

    db.update_user_state(target_user_id, f"user_{target_user_id}", "paid")
    cancel_retargeting(context, target_user_id)

    logger.info("Подписка активирована админом для пользователя %s", target_user_id)

    await update.message.reply_text(
        f"✅ Оплата подтверждена!\n\n"
        f"👤 Пользователь: {target_user_id}\n"
        f"🧾 Заказ: #{inv_id}\n"
        f"📅 Подписка до: {format_expires_at(expires_at)}"
    )

    try:
        await bot_send_with_cleanup(
            context,
            target_user_id,
            T("after_payment"),
            reply_markup=build_after_payment_keyboard(),
        )
    except Exception as e:
        logger.warning("Не удалось отправить уведомление пользователю %s: %s", target_user_id, e)


def resolve_target_user(arg: str) -> Tuple[Optional[int], Optional[str], Optional[str]]:
    """
    Разобрать аргумент админской команды: числовой id или @username.

    Возвращает (user_id, username, текст ошибки). username = None означает,
    что реального имени мы не знаем и сохранённое в БД трогать нельзя.
    """
    arg = (arg or "").strip()

    if arg.isdigit():
        return int(arg), None, None

    user = db.get_user_by_username(arg)
    if not user:
        return None, None, (
            f"❌ Пользователь {arg} не найден.\n\n"
            "В базу человек попадает, только когда пишет боту в личку. "
            "Попросите его нажать /start или укажите числовой user_id."
        )

    return user["user_id"], user.get("username"), None


async def grant_access(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Выдать доступ вручную, без оплаты, на произвольный срок.

    Подписка создаётся без anchor_inv_id, поэтому автосписания не будет,
    а по истечении срока ежедневная проверка кикнет человека из канала.
    """
    user = update.effective_user

    if not is_admin(user.id):
        await update.message.reply_text("❌ У вас нет доступа к этой команде")
        return

    args = context.args
    if len(args) < 2:
        await update.message.reply_text(
            "Использование: /grant <user_id|@username> <ДД.ММ.ГГГГ> [ЧЧ:ММ]\n\n"
            "Время — по Алматы, по умолчанию 23:59.\n"
            "Пример: /grant @ivan 29.09.2026 12:00"
        )
        return

    target_user_id, target_username, error = resolve_target_user(args[0])
    if error:
        await update.message.reply_text(error)
        return

    try:
        local_expires = datetime.strptime(args[1], "%d.%m.%Y")
        if len(args) > 2:
            parsed_time = datetime.strptime(args[2], "%H:%M")
            local_expires = local_expires.replace(hour=parsed_time.hour, minute=parsed_time.minute)
        else:
            local_expires = local_expires.replace(hour=23, minute=59)
    except ValueError:
        await update.message.reply_text("❌ Неверный формат даты. Нужно ДД.ММ.ГГГГ и, при желании, ЧЧ:ММ")
        return

    expires_at = almaty_to_utc_naive(local_expires)
    if expires_at <= utc_now():
        await update.message.reply_text("❌ Дата уже прошла — доступ выдавать нечем")
        return

    db.add_subscription(
        user_id=target_user_id,
        username=target_username,
        expires_at=expires_at,
        payment_amount=0,
        anchor_inv_id=None,
        next_charge_at=None,
    )
    cancel_retargeting(context, target_user_id)

    logger.info(
        "Доступ выдан вручную: user=%s до %s (админ %s)",
        target_user_id,
        expires_at,
        user.id,
    )

    await update.message.reply_text(
        f"✅ Доступ выдан вручную\n\n"
        f"👤 Пользователь: {target_user_id}"
        f"{f' (@{target_username})' if target_username else ''}\n"
        f"📅 Действует до: {format_expires_at(expires_at)}\n"
        f"💳 Автосписания не будет — по истечении срока человек будет удалён из канала."
    )

    try:
        await bot_send_with_cleanup(
            context,
            target_user_id,
            f"Доступ к каналу Korkut ipoteka открыт до {format_expires_at(expires_at)} ✅\n\n"
            "Автоматическое списание не подключено: когда срок закончится, "
            "доступ закроется. Продлить — командой /subscribe.",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)]]
            ),
        )
    except Exception as e:
        logger.warning("Не удалось уведомить пользователя %s о выдаче доступа: %s", target_user_id, e)


async def whois(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Показать админу id, состояние воронки, подписку и членство в канале."""
    user = update.effective_user

    if not is_admin(user.id):
        await update.message.reply_text("❌ У вас нет доступа к этой команде")
        return

    if not context.args:
        await update.message.reply_text("Использование: /whois <user_id|@username>")
        return

    target_user_id, target_username, error = resolve_target_user(context.args[0])
    if error:
        await update.message.reply_text(error)
        return

    subscription = db.get_subscription(target_user_id)

    lines = [f"👤 user_id: {target_user_id}"]
    if target_username:
        lines.append(f"🔖 username: @{target_username}")

    if subscription:
        expires_at = _to_utc_naive(subscription.get("expires_at"))
        lines.append(f"📅 Подписка до: {format_expires_at(expires_at)}")
        lines.append(f"📊 Статус: {describe_subscription(subscription)}")
        lines.append(
            "💳 Автоплатёж: "
            + ("подключён" if subscription.get("anchor_inv_id") else "нет (выдано вручную)")
        )
    else:
        lines.append("📅 Активной подписки нет")

    try:
        member = await context.bot.get_chat_member(chat_id=CHANNEL_ID, user_id=target_user_id)
        lines.append(f"📡 В канале: {member.status}")
    except Exception as e:
        lines.append(f"📡 В канале: не удалось проверить ({e})")

    await update.message.reply_text("\n".join(lines))


async def edit_texts_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Список редактируемых текстов воронки (только для админов)."""
    user = update.effective_user
    if not is_admin(user.id):
        await update.message.reply_text("❌ У вас нет доступа к этой команде")
        return

    def label(key: str) -> str:
        parts = []
        if block_photo(key) is not None:
            parts.append("🖼")
        if key in TEXT_OVERRIDES:
            parts.append("✏️")
        parts.append(key)
        if key in TEXT_OVERRIDES:
            parts.append("(изменён)")
        return " ".join(parts)

    keyboard = [
        [InlineKeyboardButton(label(key), callback_data=f"edittext_{key}")]
        for key in DEFAULT_TEXTS
    ]
    await update.message.reply_text(
        "Выберите блок для редактирования (🖼 — с фото):",
        reply_markup=InlineKeyboardMarkup(keyboard),
    )


async def edit_text_pick(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Показать текущее значение выбранного текста и попросить новое."""
    query = update.callback_query
    user = update.effective_user
    await query.answer()
    if not is_admin(user.id):
        return

    key = query.data.removeprefix("edittext_")
    if key not in DEFAULT_TEXTS:
        return
    context.user_data["awaiting_text_key"] = key
    context.user_data.pop("awaiting_photo_key", None)

    photo = block_photo(key)
    buttons = [[InlineKeyboardButton(
        "🖼 Заменить фото" if photo is not None else "🖼 Добавить фото",
        callback_data=f"setphoto_{key}",
    )]]
    if photo is not None:
        buttons.append([InlineKeyboardButton("🗑 Убрать фото", callback_data=f"delphoto_{key}")])
    if key in TEXT_OVERRIDES:
        buttons.append([InlineKeyboardButton("↩️ Сбросить текст к исходному", callback_data=f"reset_{key}")])

    if photo is not None:
        await send_block(context.bot, query.message.chat_id, key, f"Текущее фото блока «{key}».")

    await query.message.reply_text(
        f"Текущий текст «{key}»:\n\n{T(key)}\n\n"
        "Отправьте следующим сообщением новый текст для этого блока.",
        reply_markup=InlineKeyboardMarkup(buttons),
    )


async def set_photo_pick(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Ждать от админа фото для выбранного блока."""
    query = update.callback_query
    user = update.effective_user
    await query.answer()
    if not is_admin(user.id):
        return

    key = query.data.removeprefix("setphoto_")
    if key not in DEFAULT_TEXTS:
        return
    context.user_data["awaiting_photo_key"] = key
    context.user_data.pop("awaiting_text_key", None)
    await query.message.reply_text(
        f"Пришлите следующим сообщением фото для блока «{key}» "
        "(как фото, не файлом)."
        + (f"\n\n⚠️ Текст блока длиннее {CAPTION_LIMIT} символов — фото уйдёт "
           "отдельным сообщением перед текстом." if len(T(key)) > CAPTION_LIMIT else "")
    )


async def handle_admin_photo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Сохранить присланное админом фото для блока, выбранного в /edittexts."""
    user = update.effective_user
    message = update.effective_message
    if not user or not message or not message.photo:
        return
    key = context.user_data.get("awaiting_photo_key")
    if not key or not is_admin(user.id):
        return

    file_id = message.photo[-1].file_id  # самое большое разрешение
    db.set_media(key, file_id)
    MEDIA_OVERRIDES[key] = file_id
    context.user_data.pop("awaiting_photo_key", None)
    await message.reply_text(f"✅ Фото для блока «{key}» обновлено.")


async def delete_photo_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Убрать фото у блока (включая дефолтную картинку из репозитория)."""
    query = update.callback_query
    user = update.effective_user
    await query.answer()
    if not is_admin(user.id):
        return

    key = query.data.removeprefix("delphoto_")
    if key not in DEFAULT_TEXTS:
        return
    if key in DEFAULT_MEDIA:
        # Пустой file_id перекрывает дефолтную картинку.
        db.set_media(key, "")
        MEDIA_OVERRIDES[key] = ""
    else:
        db.reset_media(key)
        MEDIA_OVERRIDES.pop(key, None)
    context.user_data.pop("awaiting_photo_key", None)
    await query.message.reply_text(f"✅ Фото у блока «{key}» убрано.")


async def reset_text_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Сбросить переопределение текста к исходному значению из кода."""
    query = update.callback_query
    user = update.effective_user
    await query.answer()
    if not is_admin(user.id):
        return

    key = query.data.removeprefix("reset_")
    db.reset_text(key)
    TEXT_OVERRIDES.pop(key, None)
    context.user_data.pop("awaiting_text_key", None)
    await query.message.reply_text(f"✅ Текст «{key}» сброшен к исходному.")


def build_account_keyboard(subscription: Optional[dict]) -> InlineKeyboardMarkup:
    if subscription and is_subscription_active(subscription):
        if subscription.get("cancel_requested"):
            keyboard = [
                [InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)],
                [InlineKeyboardButton("💳 Оформить подписку заново", callback_data="funnel_offer_agreement")],
                [InlineKeyboardButton("📄 Оферта", url=OFFER_AGREEMENT_URL)],
            ]
        else:
            keyboard = [
                [InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)],
                [InlineKeyboardButton("🚫 Отключить автоплатёж", callback_data="cancel_subscription")],
                [InlineKeyboardButton("📄 Оферта", url=OFFER_AGREEMENT_URL)],
            ]
    else:
        keyboard = [
            [InlineKeyboardButton("Оформить подписку", callback_data="funnel_offer_agreement")],
            [InlineKeyboardButton("Узнать подробнее", callback_data="funnel_details")],
        ]

    return InlineKeyboardMarkup(keyboard)


async def show_account(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query:
        await query.answer()
        message_obj = query.message
    else:
        message_obj = update.message

    user = update.effective_user
    subscription = db.get_subscription(user.id)

    if subscription and is_subscription_active(subscription):
        text = (
            "👤 Личный кабинет\n\n"
            f"{describe_subscription(subscription)}"
        )
        await reply_with_cleanup(
            message_obj,
            context,
            text,
            reply_markup=build_account_keyboard(subscription),
        )
        return

    text = (
        "👤 Личный кабинет\n\n"
        "Статус: нет активной подписки.\n"
        "Вы можете оформить доступ к каналу в любой момент."
    )

    await message_obj.reply_text(
        text,
        reply_markup=build_account_keyboard(subscription)
    )


async def cancel_subscription_action(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query:
        await query.answer()
        message_obj = query.message
    else:
        message_obj = update.message

    user = update.effective_user
    subscription = db.get_subscription(user.id)

    if not subscription or not is_subscription_active(subscription):
        keyboard = [
            [InlineKeyboardButton("Оформить подписку", callback_data="funnel_offer_agreement")],
            [InlineKeyboardButton("Узнать подробнее", callback_data="funnel_details")],
        ]
        await message_obj.reply_text(
            "❌ У тебя нет активной подписки.",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
        return

    expires_str = format_expires_at(subscription["expires_at"])

    if subscription.get("cancel_requested"):
        keyboard = [
            [InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)],
            [InlineKeyboardButton("👤 Личный кабинет", callback_data="account")],
        ]
        await reply_with_cleanup(
            message_obj,
            context,
            f"🔕 Автоплатёж уже отключён.\nДоступ действует до: {expires_str}.",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
        return

    db.request_cancel_subscription(user.id)
    cancel_retargeting(context, user.id)

    keyboard = [
        [InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)],
        [InlineKeyboardButton("👤 Личный кабинет", callback_data="account")],
    ]

    await reply_with_cleanup(
        message_obj,
        context,
        "✅ Автоплатёж отключён.\nСписания больше не будут выполняться автоматически.\n"
        f"Доступ к каналу сохранится до: {expires_str}.",
        reply_markup=InlineKeyboardMarkup(keyboard),
    )


async def handle_join_request(update: Update, context: ContextTypes.DEFAULT_TYPE):
    req = update.chat_join_request
    user_id = req.from_user.id
    username = req.from_user.username or req.from_user.first_name or "user"
    subscription = db.get_subscription(user_id)

    if is_subscription_active(subscription):
        await context.bot.approve_chat_join_request(chat_id=req.chat.id, user_id=user_id)
        try:
            await bot_send_with_cleanup(
                context,
                user_id,
                "✅ Доступ в канал подтверждён. Добро пожаловать!",
            )
        except Exception as e:
            logger.warning("Не удалось отправить сообщение после approve %s: %s", user_id, e)
        logger.info("Join approved: user=%s (%s)", user_id, username)
        return

    await context.bot.decline_chat_join_request(chat_id=req.chat.id, user_id=user_id)
    keyboard = [
        [InlineKeyboardButton("Оформить подписку", callback_data="funnel_offer_agreement")],
        [InlineKeyboardButton("Узнать подробнее", callback_data="funnel_details")],
    ]
    try:
        await bot_send_with_cleanup(
            context,
            user_id,
            "❌ Заявка отклонена: активной подписки нет.\nОформите подписку, и доступ будет открыт автоматически.",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
    except Exception as e:
        logger.warning("Не удалось отправить отказ пользователю %s: %s", user_id, e)
    logger.info("Join declined (no active sub): user=%s (%s)", user_id, username)


async def subscribe(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    subscription = db.get_subscription(user.id)

    if is_subscription_active(subscription):
        expires_at = format_expires_at(subscription["expires_at"])
        keyboard = [
            [InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)],
            [InlineKeyboardButton("🚫 Отключить автоплатёж", callback_data="cancel_subscription")],
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        status_text = (
            f"🔕 Автоплатеж отключён.\n"
            f"Доступ действует до {expires_at}\n\n"
            f"🔗 Ссылка на канал ниже 👇"
            if subscription.get("cancel_requested")
            else f"✅ У тебя уже есть активная подписка до {expires_at}\n\n"
                 f"Вот ссылка на канал 👇"
        )

        await reply_with_cleanup(
            update.message,
            context,
            status_text,
            reply_markup=reply_markup,
        )
        return

    db.update_user_state(user.id, user.username or user.first_name, "offer_agreement")

    inv_id = db.next_invoice_id()
    description = "Подписка на канал Korkut Ipoteka"

    try:
        payment_link = generate_payment_link_manual(
            inv_id=inv_id,
            out_sum=SUBSCRIPTION_PRICE,
            description=description,
            user_id=user.id,
            recurring=True,
        )

        keyboard = [
            [InlineKeyboardButton("💳 Оплатить", url=payment_link)],
            [InlineKeyboardButton("📄 Публичная оферта", url=OFFER_AGREEMENT_URL)],
            [InlineKeyboardButton("🔒 Политика конфиденциальности", url=PRIVACY_POLICY_URL)],
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)

        await update.message.reply_text(
            T("offer_agreement").format(price=SUBSCRIPTION_PRICE),
            reply_markup=reply_markup
        )

        schedule_retargeting(context, user.id)
    except Exception as e:
        logger.error("Ошибка при создании ссылки на оплату: %s", e)
        await update.message.reply_text(
            "❌ Произошла ошибка при создании ссылки на оплату.\n"
            "Попробуйте позже или обратитесь к администратору."
        )


async def check_subscription_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    subscription = db.get_subscription(user.id)

    if subscription:
        expires_at = subscription["expires_at"]
        if is_subscription_active(subscription):
            expires_str = format_expires_at(expires_at)
            keyboard = [
                [InlineKeyboardButton("🔗 Перейти в канал", url=CHANNEL_LINK)],
                [InlineKeyboardButton("🚫 Отключить автоплатёж", callback_data="cancel_subscription")],
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)
            status_line = (
                f"🔕 Автоплатеж отключён\n"
                f"📅 Доступ до: {expires_str}"
                if subscription.get("cancel_requested")
                else f"✅ У тебя есть активная подписка\n\n"
                     f"📅 Действует до: {expires_str}"
            )

            await reply_with_cleanup(
                update.message,
                context,
                status_line,
                reply_markup=reply_markup,
            )
        else:
            keyboard = [[InlineKeyboardButton("👉 Подписка и доступ", callback_data="funnel_offer_agreement")]]
            reply_markup = InlineKeyboardMarkup(keyboard)

            await update.message.reply_text(
                f"❌ Твоя подписка истекла {format_expires_at(expires_at)}\n\n"
                f"Нажми кнопку ниже, чтобы продлить 👇",
                reply_markup=reply_markup
            )
    else:
        keyboard = [[InlineKeyboardButton("👉 Что внутри", callback_data="funnel_want")]]
        reply_markup = InlineKeyboardMarkup(keyboard)

        await update.message.reply_text(
            "❌ У тебя нет активной подписки\n\n"
            "Хочешь узнать, что внутри канала? 👇",
            reply_markup=reply_markup
        )


async def admin_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user

    if not is_admin(user.id):
        await update.message.reply_text("❌ У вас нет доступа к этой команде")
        return

    stats = db.get_statistics()
    funnel_stats = db.get_funnel_statistics()

    mode = "🧪 ТЕСТОВЫЙ" if ROBOKASSA_TEST_MODE else "💳 БОЕВОЙ"

    await update.message.reply_text(
        f"📊 Статистика бота:\n\n"
        f"👥 Всего пользователей: {stats['total_users']}\n"
        f"✅ Активных подписок: {stats['active_subscriptions']}\n"
        f"❌ Истекших подписок: {stats['expired_subscriptions']}\n"
        f"💰 Всего платежей: {stats['total_payments']}\n\n"
        f"📈 Воронка продаж:\n"
        f"• Начали: {funnel_stats.get('start', 0)}\n"
        f"• Нажали 'Хочу': {funnel_stats.get('want', 0)}\n"
        f"• Дошли до оплаты: {funnel_stats.get('payment', 0)}\n"
        f"• Оплатили: {funnel_stats.get('paid', 0)}\n\n"
        f"Режим Robokassa: {mode}"
    )


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    help_text = (
        "📚 Доступные команды:\n\n"
        "/start - Начать работу с ботом\n"
        "/subscribe - Оформить подписку\n"
        "/check - Проверить статус подписки\n"
        "/account - Личный кабинет\n"
        "/unsubscribe - Отключить автоплатёж\n"
        "/help - Показать справку\n"
    )

    if is_admin(update.effective_user.id):
        help_text += (
            "\n👑 Команды администратора:\n"
            "/stats - Статистика бота\n"
            "/confirm_payment <user_id> <inv_id> - Подтвердить оплату\n"
            "/grant <user_id|@username> <ДД.ММ.ГГГГ> [ЧЧ:ММ] - Выдать доступ вручную\n"
            "/whois <user_id|@username> - Найти пользователя и его подписку\n"
            "/check_subs - Ручная проверка подписок\n"
            "/edittexts - Редактировать тексты воронки\n"
        )

    await update.message.reply_text(help_text)


TIMEZONE = pytz.timezone("Asia/Almaty")
RECURRING_LEAD_TIME = timedelta(days=RECURRING_LEAD_DAYS)
RECURRING_RETRY_DELAY = timedelta(days=RECURRING_RETRY_DAYS)

# За сколько дней предупреждать о предстоящем автосписании.
WARN_BEFORE_CHARGE_DAYS = 3

# Сколько доступ сохраняется после истечения, пока идут повторные попытки списания.
RECURRING_GRACE = RECURRING_RETRY_DELAY * RECURRING_MAX_FAILURES


async def perform_recurring_charge(
    user_id: int,
    previous_inv_id: int,
    amount: float,
    *,
    new_inv_id: int,
    description: str = "Подписка на канал Korkut Ipoteka",
) -> tuple[bool, Optional[str]]:
    """
    Дочерний рекуррентный платёж Robokassa.
    OK от Robokassa = операция создана, а не факт списания.
    """
    out_sum_str = f"{float(amount):.6f}"

    shp = {"Shp_user_id": str(user_id), "Shp_interface": "link"}
    signature = _make_recurring_signature(
        ROBOKASSA_MERCHANT_LOGIN,
        out_sum_str,
        new_inv_id,
        ROBOKASSA_PASSWORD_1,
        shp=shp,
    )

    payload = {
        "MerchantLogin": ROBOKASSA_MERCHANT_LOGIN,
        "InvoiceID": str(new_inv_id),
        "PreviousInvoiceID": str(previous_inv_id),
        "OutSum": out_sum_str,
        "Description": description,
        "SignatureValue": signature,
        "Shp_interface": "link",
        "Shp_user_id": str(user_id),
    }

    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post("https://auth.robokassa.kz/Merchant/Recurring", data=payload)

        if resp.status_code == 200 and resp.text.strip().startswith("OK"):
            return True, None

        return False, f"Recurring failed: {resp.status_code} {resp.text}"
    except Exception as e:
        return False, f"Recurring exception: {e}"


async def process_recurring_charges(context: ContextTypes.DEFAULT_TYPE):
    """
    Ежедневная обработка автосписаний.

    Логика:
    - создаём pending за RECURRING_LEAD_TIME до expires_at
    - если pending уже есть, новый recurring не создаём
    - expires_at не трогаем до подтверждения через Result URL
    """
    now_local = utc_now()
    charge_window_end = now_local + RECURRING_LEAD_TIME

    subs = db.get_recurring_candidates()

    for sub in subs:
        if sub.get("cancel_requested"):
            continue

        user_id = sub["user_id"]
        username = sub.get("username", "Пользователь")
        anchor_inv_id = sub.get("anchor_inv_id")
        expires_at = _to_utc_naive(sub.get("expires_at"))
        next_charge_at = _to_utc_naive(sub.get("next_charge_at"))

        if not anchor_inv_id or not expires_at:
            continue

        current_sub = db.get_subscription(user_id)
        if not current_sub:
            continue

        if expires_at > charge_window_end:
            continue

        if next_charge_at and next_charge_at > now_local:
            continue

        if current_sub.get("pending_inv_id"):
            logger.info(
                "Skip recurring: pending exists user=%s pending_inv_id=%s",
                user_id,
                current_sub.get("pending_inv_id"),
            )
            continue

        new_inv_id = db.next_invoice_id()

        success, error = await perform_recurring_charge(
            user_id=user_id,
            previous_inv_id=anchor_inv_id,
            amount=SUBSCRIPTION_PRICE,
            new_inv_id=new_inv_id,
            description="Подписка на канал Korkut Ipoteka",
        )

        if success:
            db.set_pending_charge(
                user_id=user_id,
                pending_inv_id=new_inv_id,
                amount=float(SUBSCRIPTION_PRICE),
                created_at=now_local,
            )

            db.update_charge_schedule(
                user_id=user_id,
                next_charge_at=now_local + RECURRING_RETRY_DELAY,
                anchor_inv_id=anchor_inv_id,
            )

            logger.info(
                "Recurring created: user=%s anchor=%s new_inv_id=%s (pending set)",
                user_id,
                anchor_inv_id,
                new_inv_id,
            )
        else:
            failures = db.increment_recurring_failures(user_id)
            logger.warning(
                "Recurring failed: user=%s anchor=%s failures=%s error=%s",
                user_id,
                anchor_inv_id,
                failures,
                error,
            )

            warn_text = (
                "❌ Не удалось выполнить автосписание.\n"
                f"Попытка {failures} из {RECURRING_MAX_FAILURES}.\n"
                "Попробуйте оплатить вручную через кнопку ниже."
            )
            keyboard = [[InlineKeyboardButton("Оплатить", callback_data="funnel_offer_agreement")]]

            try:
                await context.bot.send_message(
                    chat_id=user_id,
                    text=warn_text,
                    reply_markup=InlineKeyboardMarkup(keyboard),
                )
            except Exception as e:
                logger.warning("Не удалось отправить предупреждение пользователю %s: %s", user_id, e)

            if ADMIN_SET or ADMIN_ID:
                for admin_id in (ADMIN_SET or {ADMIN_ID}):
                    try:
                        await context.bot.send_message(
                            chat_id=admin_id,
                            text=(
                                "❌ Автосписание не удалось: "
                                f"user={user_id}, attempt={failures}/{RECURRING_MAX_FAILURES}, err={error}"
                            ),
                        )
                    except Exception:
                        pass

            if failures >= RECURRING_MAX_FAILURES:
                db.clear_pending_charge(user_id)
                db.deactivate_subscription(user_id)
                await kick_user_from_channel(context, user_id, username)

                if ADMIN_SET or ADMIN_ID:
                    for admin_id in (ADMIN_SET or {ADMIN_ID}):
                        try:
                            await context.bot.send_message(
                                chat_id=admin_id,
                                text=(
                                    f"🚫 Пользователь исключен после {failures} неудачных автосписаний: "
                                    f"user={user_id}"
                                ),
                            )
                        except Exception:
                            pass
                continue

            db.update_charge_schedule(
                user_id=user_id,
                next_charge_at=now_local + RECURRING_RETRY_DELAY,
                anchor_inv_id=anchor_inv_id,
            )


async def check_expired_subscriptions(context: ContextTypes.DEFAULT_TYPE):
    logger.info("🔍 Запуск ежедневной проверки подписок...")

    kicked_count = 0
    warned_count = 0

    try:
        now = utc_now()

        # Напоминание за 3 дня до автосписания — раньше функция существовала,
        # но её никто не вызывал, и клиенты списание не ожидали.
        warn_from = now + timedelta(days=WARN_BEFORE_CHARGE_DAYS)
        warn_to = warn_from + timedelta(days=1)
        for sub in db.get_subscriptions_expiring_between(warn_from, warn_to):
            await send_expiration_warning(
                context,
                sub["user_id"],
                WARN_BEFORE_CHARGE_DAYS,
                _to_utc_naive(sub["expires_at"]),
            )
            warned_count += 1

        all_subscriptions = db.get_all_active_subscriptions()

        for sub in all_subscriptions:
            user_id = sub["user_id"]
            username = sub.get("username", "Пользователь")
            expires_at = _to_utc_naive(sub["expires_at"])

            if expires_at <= now:
                if sub.get("pending_inv_id"):
                    pending_created_at = _to_utc_naive(sub.get("pending_created_at"))
                    pending_is_fresh = (
                        pending_created_at is not None
                        and (now - pending_created_at) <= RECURRING_RETRY_DELAY
                    )

                    if pending_is_fresh:
                        logger.info(
                            "Expired but fresh pending exists, skip kick: user=%s pending_inv_id=%s pending_created_at=%s",
                            user_id,
                            sub.get("pending_inv_id"),
                            pending_created_at,
                        )
                        continue

                    # Pending завис: очищаем блокировку кика и исключаем пользователя.
                    db.clear_pending_charge(user_id)
                    logger.warning(
                        "Expired with stale pending, clearing pending and kicking user=%s pending_inv_id=%s pending_created_at=%s",
                        user_id,
                        sub.get("pending_inv_id"),
                        pending_created_at,
                    )

                # Грейс-период: пока не исчерпаны попытки автосписания, доступ не отбираем.
                # Без этого кик в 12:00 опережал вторую и третью попытку списания в 03:00,
                # и RECURRING_MAX_FAILURES никогда не достигался.
                failures = sub.get("recurring_failure_count") or 0
                within_grace = (now - expires_at) <= RECURRING_GRACE
                if (
                    not sub.get("cancel_requested")
                    and sub.get("anchor_inv_id")
                    and failures < RECURRING_MAX_FAILURES
                    and within_grace
                ):
                    logger.info(
                        "Expired, but recurring retries left, skip kick: user=%s failures=%s/%s",
                        user_id,
                        failures,
                        RECURRING_MAX_FAILURES,
                    )
                    continue

                if await kick_user_from_channel(context, user_id, username):
                    kicked_count += 1

        logger.info(
            "✅ Проверка завершена: предупреждений отправлено: %s, кикнуто: %s",
            warned_count,
            kicked_count,
        )

        if (ADMIN_SET or ADMIN_ID) and (kicked_count > 0 or warned_count > 0):
            for admin_id in (ADMIN_SET or {ADMIN_ID}):
                try:
                    await context.bot.send_message(
                        chat_id=admin_id,
                        text=f"📊 Ежедневная проверка подписок:\n\n"
                             f"⚠️ Предупреждений отправлено: {warned_count}\n"
                             f"🚫 Пользователей кикнуто: {kicked_count}"
                    )
                except Exception:
                    pass

    except Exception as e:
        logger.error("Ошибка при проверке подписок: %s", e)
        if ADMIN_SET or ADMIN_ID:
            for admin_id in (ADMIN_SET or {ADMIN_ID}):
                try:
                    await context.bot.send_message(
                        chat_id=admin_id,
                        text=f"❌ Ошибка при проверке подписок:\n{e}"
                    )
                except Exception:
                    pass


async def send_expiration_warning(
    context: ContextTypes.DEFAULT_TYPE,
    user_id: int,
    days_left: int,
    expires_at: datetime,
):
    message = (
        f"Напоминание: через {days_left} дня произойдёт автоматическое списание "
        f"{SUBSCRIPTION_PRICE} ₸ за доступ к Korkut Ipoteka "
        f"(подписка действует до {format_expires_at(expires_at)}).\n\n"
        "Если продлевать не нужно — отключите автоплатёж командой /unsubscribe."
    )

    try:
        await context.bot.send_message(
            chat_id=user_id,
            text=message,
        )
        logger.info("Отправлено предупреждение пользователю %s (осталось %s дней)", user_id, days_left)
    except Exception as e:
        logger.warning("Не удалось отправить предупреждение пользователю %s: %s", user_id, e)


async def kick_user_from_channel(context: ContextTypes.DEFAULT_TYPE, user_id: int, username: str) -> bool:
    """
    Убрать пользователя из канала и закрыть подписку.

    Три шага разнесены намеренно:
    подписка деактивируется, даже если сам кик невозможен (например, человек —
    администратор канала: Telegram не даёт его забанить). Иначе строка остаётся
    active=TRUE навсегда, и бот каждый день заново пытается и кикнуть, и списать
    деньги по давно истёкшей подписке.

    Возвращает True, если пользователь действительно удалён из канала.
    """
    kicked = False
    try:
        await context.bot.ban_chat_member(chat_id=CHANNEL_ID, user_id=user_id)
        await context.bot.unban_chat_member(chat_id=CHANNEL_ID, user_id=user_id)
        kicked = True
        logger.info("Пользователь %s (%s) кикнут из канала (подписка истекла)", user_id, username)
    except Exception as e:
        logger.error(
            "Не удалось кикнуть пользователя %s (%s): %s. Подписка всё равно закрывается.",
            user_id,
            username,
            e,
        )

    try:
        db.deactivate_subscription(user_id)
    except Exception as e:
        logger.error("Не удалось деактивировать подписку %s: %s", user_id, e)
        return kicked

    keyboard = [[InlineKeyboardButton("🔄 Продлить подписку", callback_data="funnel_offer_agreement")]]
    try:
        await context.bot.send_message(
            chat_id=user_id,
            text="❌ Ваша подписка истекла.\n\n"
                 "Доступ к закрытому каналу приостановлен.\n\n"
                 "Чтобы вернуться, продлите подписку 👇",
            reply_markup=InlineKeyboardMarkup(keyboard),
        )
    except Exception as e:
        logger.warning("Не удалось уведомить пользователя %s об истечении: %s", user_id, e)

    return kicked


async def manual_check_subscriptions(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user

    if not is_admin(user.id):
        await update.message.reply_text("❌ У вас нет доступа к этой команде")
        return

    await update.message.reply_text("🔍 Запускаю проверку подписок...")
    await check_expired_subscriptions(context)
    await update.message.reply_text("✅ Проверка завершена!")


async def global_error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    err = context.error

    if isinstance(err, Conflict):
        logger.error(
            "Telegram polling conflict: запущено несколько инстансов бота "
            "(terminated by other getUpdates request)."
        )
        return

    if isinstance(err, (NetworkError, TimedOut)):
        logger.warning("Telegram network issue: %s", err)
        return

    if isinstance(err, RetryAfter):
        logger.warning("Telegram rate limit, retry after: %s sec", err.retry_after)
        return

    logger.exception("Unhandled bot error: %s", err)


def main():
    load_dotenv()

    if not TELEGRAM_TOKEN:
        logger.error("TELEGRAM_TOKEN не установлен!")
        return

    if not ROBOKASSA_MERCHANT_LOGIN:
        logger.error("ROBOKASSA_MERCHANT_LOGIN не установлен!")
        return

    if not ROBOKASSA_PASSWORD_1:
        logger.error("ROBOKASSA_PASSWORD_1 не установлен!")
        return

    if not ROBOKASSA_PASSWORD_2:
        logger.warning("ROBOKASSA_PASSWORD_2 не установлен - проверка подписи недоступна")

    global db
    if not DATABASE_URL:
        logger.error("DATABASE_URL не установлен!")
        return

    db = Database(DATABASE_URL)
    db.init_database()

    global TEXT_OVERRIDES
    TEXT_OVERRIDES = db.get_all_texts()
    logger.info("Загружено переопределений текста: %s", len(TEXT_OVERRIDES))
    MEDIA_OVERRIDES.clear()
    MEDIA_OVERRIDES.update(db.get_all_media())
    logger.info("Загружено фото блоков: %s", len(MEDIA_OVERRIDES))

    mode = "ТЕСТОВЫЙ" if ROBOKASSA_TEST_MODE else "БОЕВОЙ"
    logger.info("Режим Robokassa: %s", mode)
    logger.info("Цена подписки: %s KZT", SUBSCRIPTION_PRICE)

    application = ApplicationBuilder().token(TELEGRAM_TOKEN).build()

    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("subscribe", subscribe))
    application.add_handler(CommandHandler("check", check_subscription_cmd))
    application.add_handler(CommandHandler("account", show_account))
    application.add_handler(CommandHandler(["unsubscribe", "cancel"], cancel_subscription_action))
    application.add_handler(CommandHandler("stats", admin_stats))
    application.add_handler(CommandHandler("confirm_payment", confirm_payment))
    application.add_handler(CommandHandler("grant", grant_access))
    application.add_handler(CommandHandler("whois", whois))
    application.add_handler(CommandHandler("check_subs", manual_check_subscriptions))
    application.add_handler(CommandHandler("help", help_cmd))
    application.add_handler(CommandHandler("edittexts", edit_texts_cmd))
    application.add_handler(CallbackQueryHandler(edit_text_pick, pattern="^edittext_"))
    application.add_handler(CallbackQueryHandler(reset_text_cmd, pattern="^reset_"))
    application.add_handler(CallbackQueryHandler(set_photo_pick, pattern="^setphoto_"))
    application.add_handler(CallbackQueryHandler(delete_photo_cmd, pattern="^delphoto_"))
    application.add_handler(ChatJoinRequestHandler(handle_join_request))
    application.add_handler(CallbackQueryHandler(funnel_story2, pattern="^funnel_story2$"))
    application.add_handler(CallbackQueryHandler(funnel_story3, pattern="^funnel_story3$"))
    application.add_handler(CallbackQueryHandler(funnel_story4, pattern="^funnel_story4$"))
    application.add_handler(CallbackQueryHandler(funnel_story5, pattern="^funnel_story5$"))
    application.add_handler(CallbackQueryHandler(funnel_story6, pattern="^funnel_story6$"))
    application.add_handler(CallbackQueryHandler(funnel_story7, pattern="^funnel_story7$"))

    job_queue = application.job_queue
    job_queue.run_daily(
        check_expired_subscriptions,
        time=dt_time(hour=12, minute=0, second=0, tzinfo=TIMEZONE),
        name="daily_subscription_check"
    )
    job_queue.run_daily(
        process_recurring_charges,
        time=dt_time(hour=3, minute=0, second=0, tzinfo=TIMEZONE),
        name="daily_recurring_charge"
    )
    # Воркер очереди отложенных задач (ретаргетинг, удаление ссылок).
    job_queue.run_repeating(
        process_scheduled_jobs,
        interval=timedelta(minutes=1),
        first=timedelta(seconds=10),
        name="scheduled_jobs_worker",
    )
    logger.info("📅 Запланирована ежедневная проверка подписок в 12:00")
    logger.info("📅 Запланирована ежедневная обработка автосписаний в 03:00")
    logger.info("📅 Воркер отложенных задач запускается раз в минуту")

    application.add_handler(CallbackQueryHandler(funnel_want, pattern="^funnel_want$"))
    application.add_handler(CallbackQueryHandler(funnel_details, pattern="^funnel_details$"))
    application.add_handler(CallbackQueryHandler(funnel_offer_agreement, pattern="^funnel_offer_agreement$"))
    application.add_handler(CallbackQueryHandler(funnel_confirm_offer, pattern="^funnel_confirm_offer$"))
    application.add_handler(CallbackQueryHandler(funnel_payment, pattern="^funnel_payment$"))
    application.add_handler(CallbackQueryHandler(funnel_back_to_want, pattern="^funnel_back_to_want$"))
    application.add_handler(CallbackQueryHandler(funnel_doubt, pattern="^funnel_doubt$"))
    application.add_handler(CallbackQueryHandler(check_payment_callback, pattern="^check_payment_"))
    application.add_handler(CallbackQueryHandler(show_account, pattern="^account$"))
    application.add_handler(CallbackQueryHandler(cancel_subscription_action, pattern="^cancel_subscription$"))

    # Только личные чаты: иначе, попав в группу, бот отвечает на каждое сообщение
    # и складывает их в таблицу вопросов.
    application.add_handler(
        MessageHandler(
            filters.ChatType.PRIVATE & filters.TEXT & ~filters.COMMAND,
            handle_user_message,
        )
    )
    application.add_handler(
        MessageHandler(filters.ChatType.PRIVATE & filters.PHOTO, handle_admin_photo)
    )
    application.add_error_handler(global_error_handler)

    logger.info("🤖 Бот запущен и готов к работе!")

    application.run_polling(
        allowed_updates=Update.ALL_TYPES,
        bootstrap_retries=-1,
        poll_interval=1.0,
        timeout=30,
        drop_pending_updates=False,
    )


if __name__ == "__main__":
    main()