import json
import logging
import re
from datetime import datetime
from pathlib import Path
from typing import Optional, Dict, List, Any

import sqlalchemy as sa
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

logger = logging.getLogger(__name__)

SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


class Database:
    """
    Postgres-реализация хранилища.
    Схема создаётся из schema.sql при старте (идемпотентно), поэтому пустая база
    поднимается сама. Интерфейс сохранён, чтобы минимально менять остальной код бота.
    """

    def __init__(self, db_url: str):
        self.engine = create_engine(db_url, future=True, pool_pre_ping=True)
        self.Session = sessionmaker(self.engine, expire_on_commit=False, future=True)

    def init_database(self):
        """Создание схемы (если её нет) и добавление недостающих колонок/индексов."""
        try:
            with self.engine.begin() as conn:
                conn.execute(sa.text("SELECT 1"))

                # Бот и вебхук — два отдельных процесса в одном контейнере, оба
                # вызывают init_database() при старте. Без сериализации их
                # параллельные ALTER TABLE на одних и тех же таблицах иногда
                # ловят deadlock. pg_advisory_xact_lock держит лок до конца
                # транзакции (до выхода из этого with), так что второй процесс
                # просто дождётся первого, а не будет гоняться за теми же локами.
                conn.execute(sa.text("SELECT pg_advisory_xact_lock(727001)"))

                if SCHEMA_PATH.exists():
                    conn.exec_driver_sql(SCHEMA_PATH.read_text(encoding="utf-8"))
                    logger.info("Схема БД применена из %s", SCHEMA_PATH.name)
                else:
                    logger.warning("Файл схемы %s не найден, полагаемся на существующие таблицы", SCHEMA_PATH)

                conn.execute(
                    sa.text(
                        """
                        ALTER TABLE subscriptions
                        ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN DEFAULT FALSE
                        """
                    )
                )
                conn.execute(
                    sa.text(
                        """
                        ALTER TABLE subscriptions
                        ADD COLUMN IF NOT EXISTS cancel_requested_at TIMESTAMP
                        """
                    )
                )
                conn.execute(
                    sa.text(
                        """
                        ALTER TABLE subscriptions
                        ADD COLUMN IF NOT EXISTS anchor_inv_id BIGINT
                        """
                    )
                )
                conn.execute(
                    sa.text(
                        """
                        ALTER TABLE subscriptions
                        ADD COLUMN IF NOT EXISTS next_charge_at TIMESTAMP
                        """
                    )
                )
                conn.execute(
                    sa.text(
                        """
                        ALTER TABLE subscriptions
                        ADD COLUMN IF NOT EXISTS pending_inv_id BIGINT
                        """
                    )
                )
                conn.execute(
                    sa.text(
                        """
                        ALTER TABLE subscriptions
                        ADD COLUMN IF NOT EXISTS pending_amount NUMERIC
                        """
                    )
                )
                conn.execute(
                    sa.text(
                        """
                        ALTER TABLE subscriptions
                        ADD COLUMN IF NOT EXISTS pending_created_at TIMESTAMP
                        """
                    )
                )
                conn.execute(
                    sa.text(
                        """
                        ALTER TABLE subscriptions
                        ADD COLUMN IF NOT EXISTS recurring_failure_count INTEGER DEFAULT 0
                        """
                    )
                )

                # Уникальность inv_id обеспечивается payments_inv_id_uq из schema.sql:
                # обычный (не частичный) индекс, чтобы работал ON CONFLICT (inv_id).

            logger.info("Подключено к Postgres")
        except Exception as e:
            logger.error(f"Не удалось подключиться к Postgres: {e}")
            raise

    # -------------------
    # Пользователи / воронка
    # -------------------
    def update_user_state(self, user_id: int, username: str, state: str):
        """Upsert пользователя и сохранение состояния воронки."""
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    INSERT INTO users (user_id, username, state)
                    VALUES (:uid, :uname, :state)
                    ON CONFLICT (user_id) DO UPDATE
                    SET username = EXCLUDED.username,
                        state = EXCLUDED.state,
                        updated_at = now()
                    """
                ),
                {"uid": user_id, "uname": username, "state": state},
            )
        logger.info("Состояние пользователя %s обновлено: %s", user_id, state)

    def get_user_by_username(self, username: str) -> Optional[Dict[str, Any]]:
        """
        Найти пользователя по @username (без учёта регистра и ведущей собачки).

        Колонка users.username заполняется только при общении в личке с ботом,
        поэтому промах здесь означает «человек боту не писал», а не «нет такого».
        """
        uname = (username or "").strip().lstrip("@")
        if not uname:
            return None

        with self.Session() as s:
            row = (
                s.execute(
                    sa.text(
                        """
                        SELECT user_id, username, state, created_at
                        FROM users
                        WHERE lower(username) = lower(:uname)
                        ORDER BY updated_at DESC
                        LIMIT 1
                        """
                    ),
                    {"uname": uname},
                )
                .mappings()
                .first()
            )
            return dict(row) if row else None

    def save_user_question(self, user_id: int, question: str):
        """Сохранить вопрос пользователя."""
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    INSERT INTO questions (user_id, text, created_at)
                    VALUES (:uid, :txt, now())
                    """
                ),
                {"uid": user_id, "txt": question},
            )
        logger.info("Вопрос пользователя %s сохранён", user_id)

    # -------------------
    # Подписки
    # -------------------
    def add_subscription(
        self,
        user_id: int,
        username: Optional[str],
        expires_at: datetime,
        payment_amount: float,
        anchor_inv_id: Optional[int] = None,
        next_charge_at: Optional[datetime] = None,
    ):
        """
        Создать/обновить подписку и пользователя.

        username=None означает «не трогать уже сохранённый username» — это нужно
        ручной выдаче доступа по числовому id, чтобы не затереть реальный @username.
        """
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    INSERT INTO users (user_id, username)
                    VALUES (:uid, :uname)
                    ON CONFLICT (user_id) DO UPDATE
                    SET username = COALESCE(EXCLUDED.username, users.username),
                        updated_at = now()
                    """
                ),
                {"uid": user_id, "uname": username},
            )

            s.execute(
                sa.text(
                    """
                    UPDATE subscriptions
                    SET active = FALSE, updated_at = now()
                    WHERE user_id = :uid AND active = TRUE
                    """
                ),
                {"uid": user_id},
            )

            s.execute(
                sa.text(
                    """
                    INSERT INTO subscriptions (
                        user_id,
                        expires_at,
                        active,
                        created_at,
                        updated_at,
                        anchor_inv_id,
                        next_charge_at,
                        cancel_requested,
                        cancel_requested_at,
                        pending_inv_id,
                        pending_amount,
                        pending_created_at,
                        recurring_failure_count
                    )
                    VALUES (
                        :uid,
                        :exp,
                        TRUE,
                        now(),
                        now(),
                        :anchor,
                        :next_charge,
                        FALSE,
                        NULL,
                        NULL,
                        NULL,
                        NULL,
                        0
                    )
                    """
                ),
                {
                    "uid": user_id,
                    "exp": expires_at,
                    "anchor": anchor_inv_id,
                    "next_charge": next_charge_at,
                },
            )
        logger.info("Подписка создана/обновлена для пользователя %s", user_id)

    def get_subscription(self, user_id: int) -> Optional[Dict[str, Any]]:
        """Получить активную подписку пользователя (самую свежую)."""
        with self.Session() as s:
            row = (
                s.execute(
                    sa.text(
                        """
                        SELECT user_id, expires_at, active, cancel_requested, cancel_requested_at,
                               anchor_inv_id, next_charge_at, pending_inv_id, pending_amount, pending_created_at,
                               recurring_failure_count
                        FROM subscriptions
                        WHERE user_id = :uid AND active = TRUE
                        ORDER BY expires_at DESC
                        LIMIT 1
                        """
                    ),
                    {"uid": user_id},
                )
                .mappings()
                .first()
            )

            if row:
                return {
                    "user_id": row["user_id"],
                    "expires_at": row["expires_at"],
                    "active": row["active"],
                    "cancel_requested": row["cancel_requested"],
                    "cancel_requested_at": row["cancel_requested_at"],
                    "anchor_inv_id": row.get("anchor_inv_id"),
                    "next_charge_at": row.get("next_charge_at"),
                    "pending_inv_id": row.get("pending_inv_id"),
                    "pending_amount": row.get("pending_amount"),
                    "pending_created_at": row.get("pending_created_at"),
                    "recurring_failure_count": row.get("recurring_failure_count") or 0,
                }
        return None

    def get_all_active_subscriptions(self) -> List[Dict[str, Any]]:
        """Все активные подписки."""
        with self.Session() as s:
            rows = (
                s.execute(
                    sa.text(
                        """
                        SELECT s.user_id, u.username, s.expires_at, s.cancel_requested,
                               s.anchor_inv_id, s.next_charge_at,
                               s.pending_inv_id, s.pending_amount, s.pending_created_at,
                               s.recurring_failure_count
                        FROM subscriptions s
                        LEFT JOIN users u ON u.user_id = s.user_id
                        WHERE s.active = TRUE
                        """
                    )
                )
                .mappings()
                .all()
            )
            return [dict(r) for r in rows]

    def get_recurring_candidates(self) -> List[Dict[str, Any]]:
        """
        Кандидаты для логики автосписаний.
        Берём все активные подписки с anchor_inv_id и без отключённого автоплатежа.
        """
        with self.Session() as s:
            rows = (
                s.execute(
                    sa.text(
                        """
                        SELECT s.user_id, u.username, s.expires_at, s.cancel_requested,
                               s.cancel_requested_at, s.anchor_inv_id, s.next_charge_at,
                               s.pending_inv_id, s.pending_amount, s.pending_created_at,
                               s.recurring_failure_count
                        FROM subscriptions s
                        LEFT JOIN users u ON u.user_id = s.user_id
                        WHERE s.active = TRUE
                          AND COALESCE(s.cancel_requested, FALSE) = FALSE
                          AND s.anchor_inv_id IS NOT NULL
                        """
                    )
                )
                .mappings()
                .all()
            )
            return [dict(r) for r in rows]

    def deactivate_subscription(self, user_id: int):
        """Деактивировать подписку пользователя."""
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    UPDATE subscriptions
                    SET active = FALSE, updated_at = now()
                    WHERE user_id = :uid AND active = TRUE
                    """
                ),
                {"uid": user_id},
            )
        logger.info("Подписка деактивирована для пользователя %s", user_id)

    def renew_subscription(
        self,
        user_id: int,
        expires_at: datetime,
        next_charge_at: Optional[datetime],
        anchor_inv_id: Optional[int] = None,
    ):
        """
        Обновить сроки активной подписки пользователя.
        Использовать ТОЛЬКО после подтверждённой оплаты.
        """
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    UPDATE subscriptions
                    SET expires_at = :exp,
                        next_charge_at = :next_charge,
                        anchor_inv_id = COALESCE(:anchor, anchor_inv_id),
                        recurring_failure_count = 0,
                        updated_at = now()
                    WHERE user_id = :uid AND active = TRUE
                    """
                ),
                {
                    "uid": user_id,
                    "exp": expires_at,
                    "next_charge": next_charge_at,
                    "anchor": anchor_inv_id,
                },
            )
        logger.info("Подписка обновлена для пользователя %s", user_id)

    def update_charge_schedule(
        self,
        user_id: int,
        *,
        next_charge_at: Optional[datetime],
        anchor_inv_id: Optional[int] = None,
    ):
        """
        Обновить только график списания, не меняя expires_at.
        Использовать для pending / повторных попыток recurring.
        """
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    UPDATE subscriptions
                    SET next_charge_at = :next_charge,
                        anchor_inv_id = COALESCE(:anchor, anchor_inv_id),
                        updated_at = now()
                    WHERE user_id = :uid AND active = TRUE
                    """
                ),
                {
                    "uid": user_id,
                    "next_charge": next_charge_at,
                    "anchor": anchor_inv_id,
                },
            )
        logger.info("График списания обновлён для пользователя %s", user_id)

    def request_cancel_subscription(self, user_id: int) -> Optional[Dict[str, Any]]:
        """
        Пометить автоплатеж как отключённый, оставить доступ до конца оплаченного периода.
        Возвращает данные по подписке или None, если активной нет.
        """
        with self.Session() as s, s.begin():
            row = (
                s.execute(
                    sa.text(
                        """
                        SELECT user_id, expires_at, cancel_requested
                        FROM subscriptions
                        WHERE user_id = :uid AND active = TRUE
                        ORDER BY expires_at DESC
                        LIMIT 1
                        """
                    ),
                    {"uid": user_id},
                )
                .mappings()
                .first()
            )

            if not row:
                return None

            result = dict(row)

            if not row["cancel_requested"]:
                s.execute(
                    sa.text(
                        """
                        UPDATE subscriptions
                        SET cancel_requested = TRUE,
                            cancel_requested_at = now(),
                            updated_at = now()
                        WHERE user_id = :uid AND active = TRUE
                        """
                    ),
                    {"uid": user_id},
                )
                result["cancel_requested"] = True

        return result

    # -------------------
    # Платежи
    # -------------------
    @staticmethod
    def _extract_inv_id(invoice_payload: str) -> Optional[int]:
        """Пытаемся вытащить числовой inv_id из строки payload."""
        if not invoice_payload:
            return None
        match = re.search(r"(\d+)", invoice_payload)
        return int(match.group(1)) if match else None

    def next_invoice_id(self) -> int:
        """
        Следующий номер счёта Robokassa из общей последовательности.
        Процессы бота и вебхука берут номера отсюда, поэтому коллизии невозможны
        (в отличие от прежнего int(time.time()*1000) % 2**31, который повторялся раз в ~25 дней).
        """
        with self.Session() as s, s.begin():
            return int(s.execute(sa.text("SELECT nextval('invoice_id_seq')")).scalar_one())

    def payment_exists(self, inv_id: int) -> bool:
        """Проверить, есть ли уже платёж с этим inv_id."""
        with self.Session() as s:
            row = s.execute(
                sa.text("SELECT 1 FROM payments WHERE inv_id = :inv LIMIT 1"),
                {"inv": inv_id},
            ).first()
            return bool(row)

    def claim_payment(
        self,
        user_id: int,
        amount: float,
        currency: str = "KZT",
        inv_id: Optional[int] = None,
        raw_payload: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """
        Атомарно «застолбить» платёж: вставка строки платежа и есть механизм идемпотентности.

        Возвращает True, если платёж записан этим вызовом (его нужно обработать),
        и False, если такой inv_id уже был (повторный Result URL — обработку пропускаем).
        Именно вставка, а не отдельный SELECT, защищает от гонки при ретраях Robokassa:
        раньше два параллельных колбэка проходили проверку и продлевали подписку дважды.
        """
        raw_json = json.dumps(raw_payload or {}, ensure_ascii=False)

        with self.Session() as s, s.begin():
            row = s.execute(
                sa.text(
                    """
                    INSERT INTO payments (user_id, inv_id, amount, currency, status, raw_payload, created_at)
                    VALUES (:uid, :inv, :amt, :cur, 'paid', CAST(:rawp AS jsonb), now())
                    ON CONFLICT (inv_id) DO NOTHING
                    RETURNING id
                    """
                ),
                {"uid": user_id, "inv": inv_id, "amt": amount, "cur": currency, "rawp": raw_json},
            ).first()

        claimed = row is not None
        logger.info(
            "claim_payment: user=%s inv_id=%s claimed=%s",
            user_id,
            inv_id,
            claimed,
        )
        return claimed

    def add_payment(
        self,
        user_id: int,
        amount: float,
        currency: str = "KZT",
        invoice_payload: str = "",
        inv_id: Optional[int] = None,
        raw_payload: Optional[Dict[str, Any]] = None,
    ):
        """Записать платёж как оплаченный."""
        inv = inv_id or self._extract_inv_id(invoice_payload)
        raw_json = json.dumps(raw_payload or {"invoice_payload": invoice_payload})

        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    INSERT INTO payments (user_id, inv_id, amount, currency, status, raw_payload, created_at)
                    VALUES (:uid, :inv, :amt, :cur, 'paid', CAST(:rawp AS jsonb), now())
                    ON CONFLICT (inv_id) DO NOTHING
                    """
                ),
                {"uid": user_id, "inv": inv, "amt": amount, "cur": currency, "rawp": raw_json},
            )
        logger.info("Платёж записан: user=%s, inv_id=%s, amount=%s %s", user_id, inv, amount, currency)

    # -------------------
    # Pending recurring
    # -------------------
    def set_pending_charge(self, user_id: int, pending_inv_id: int, amount: float, created_at: datetime):
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    UPDATE subscriptions
                    SET pending_inv_id = :pinv,
                        pending_amount = :amt,
                        pending_created_at = :pcreated,
                        updated_at = now()
                    WHERE user_id = :uid AND active = TRUE
                    """
                ),
                {"pinv": pending_inv_id, "amt": amount, "pcreated": created_at, "uid": user_id},
            )
        logger.info("Pending charge set: user=%s inv=%s", user_id, pending_inv_id)

    def clear_pending_charge(self, user_id: int):
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    UPDATE subscriptions
                    SET pending_inv_id = NULL,
                        pending_amount = NULL,
                        pending_created_at = NULL,
                        updated_at = now()
                    WHERE user_id = :uid AND active = TRUE
                    """
                ),
                {"uid": user_id},
            )
        logger.info("Pending charge cleared: user=%s", user_id)

    def increment_recurring_failures(self, user_id: int) -> int:
        """Увеличить счётчик подряд неудачных автосписаний и вернуть новое значение."""
        with self.Session() as s, s.begin():
            row = (
                s.execute(
                    sa.text(
                        """
                        UPDATE subscriptions
                        SET recurring_failure_count = COALESCE(recurring_failure_count, 0) + 1,
                            updated_at = now()
                        WHERE user_id = :uid AND active = TRUE
                        RETURNING recurring_failure_count
                        """
                    ),
                    {"uid": user_id},
                )
                .mappings()
                .first()
            )
        return int((row or {}).get("recurring_failure_count") or 0)

    # -------------------
    # Отложенные задачи (переживают рестарт контейнера)
    # -------------------
    def schedule_job(self, kind: str, user_id: int, run_at: datetime, payload: Optional[Dict[str, Any]] = None):
        """
        Поставить отложенную задачу. Повторная постановка того же kind для того же
        пользователя перезаписывает время — так работает перезапуск воронки ретаргетинга.
        """
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    INSERT INTO scheduled_jobs (kind, user_id, run_at, payload)
                    VALUES (:kind, :uid, :run_at, CAST(:payload AS jsonb))
                    ON CONFLICT (kind, user_id) WHERE done_at IS NULL
                    DO UPDATE SET run_at = EXCLUDED.run_at, payload = EXCLUDED.payload
                    """
                ),
                {
                    "kind": kind,
                    "uid": user_id,
                    "run_at": run_at,
                    "payload": json.dumps(payload or {}, ensure_ascii=False),
                },
            )

    def cancel_jobs(self, user_id: int, kind_prefix: str = ""):
        """Снять незавершённые задачи пользователя (например, весь ретаргетинг после оплаты)."""
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    UPDATE scheduled_jobs
                    SET done_at = now()
                    WHERE user_id = :uid AND done_at IS NULL AND kind LIKE :pref
                    """
                ),
                {"uid": user_id, "pref": f"{kind_prefix}%"},
            )

    def claim_due_jobs(self, now: datetime, limit: int = 100) -> List[Dict[str, Any]]:
        """
        Забрать созревшие задачи, пометив их выполненными в той же транзакции.
        SKIP LOCKED — чтобы два процесса не выполнили одну задачу дважды.
        """
        with self.Session() as s, s.begin():
            rows = (
                s.execute(
                    sa.text(
                        """
                        UPDATE scheduled_jobs
                        SET done_at = now()
                        WHERE id IN (
                            SELECT id FROM scheduled_jobs
                            WHERE done_at IS NULL AND run_at <= :now
                            ORDER BY run_at
                            LIMIT :lim
                            FOR UPDATE SKIP LOCKED
                        )
                        RETURNING id, kind, user_id, run_at, payload
                        """
                    ),
                    {"now": now, "lim": limit},
                )
                .mappings()
                .all()
            )
            return [dict(r) for r in rows]

    def get_subscriptions_expiring_between(self, start: datetime, end: datetime) -> List[Dict[str, Any]]:
        """
        Активные подписки с автопродлением, у которых списание попадает в окно [start, end).

        anchor_inv_id IS NOT NULL обязателен: без якорного счёта автосписания не будет
        (см. get_recurring_candidates), и предупреждение «скоро спишем деньги» стало бы
        враньём для доступа, выданного вручную.
        """
        with self.Session() as s:
            rows = (
                s.execute(
                    sa.text(
                        """
                        SELECT s.user_id, u.username, s.expires_at, s.cancel_requested
                        FROM subscriptions s
                        LEFT JOIN users u ON u.user_id = s.user_id
                        WHERE s.active = TRUE
                          AND COALESCE(s.cancel_requested, FALSE) = FALSE
                          AND s.anchor_inv_id IS NOT NULL
                          AND s.expires_at >= :start
                          AND s.expires_at < :end
                        """
                    ),
                    {"start": start, "end": end},
                )
                .mappings()
                .all()
            )
            return [dict(r) for r in rows]

    # -------------------
    # Статистика
    # -------------------
    def get_statistics(self) -> Dict[str, Any]:
        """Агрегированные числа по пользователям/подпискам/платежам."""
        with self.Session() as s:
            total_users = s.execute(sa.text("SELECT count(*) FROM users")).scalar() or 0
            active_subs = s.execute(
                sa.text("SELECT count(*) FROM subscriptions WHERE active = TRUE AND expires_at > now()")
            ).scalar() or 0
            expired_subs = s.execute(
                sa.text("SELECT count(*) FROM subscriptions WHERE active = TRUE AND expires_at <= now()")
            ).scalar() or 0
            total_payments = s.execute(sa.text("SELECT count(*) FROM payments")).scalar() or 0

        return {
            "total_users": total_users,
            "active_subscriptions": active_subs,
            "expired_subscriptions": expired_subs,
            "total_payments": total_payments,
        }

    def get_funnel_statistics(self) -> Dict[str, int]:
        """Количество пользователей по состояниям воронки (поле state в users)."""
        with self.Session() as s:
            rows = (
                s.execute(sa.text("SELECT state, count(*) AS c FROM users GROUP BY state"))
                .mappings()
                .all()
            )
        return {r["state"]: r["c"] for r in rows if r["state"] is not None}

    # -------------------
    # Тексты воронки (переопределения, редактируемые из Telegram)
    # -------------------
    def get_all_texts(self) -> Dict[str, str]:
        """Все переопределённые тексты. Ключей, которые не меняли, здесь нет."""
        with self.Session() as s:
            rows = s.execute(sa.text("SELECT key, value FROM bot_texts")).all()
        return {key: value for key, value in rows}

    def set_text(self, key: str, value: str):
        """Upsert переопределения текста."""
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    INSERT INTO bot_texts (key, value)
                    VALUES (:key, :value)
                    ON CONFLICT (key) DO UPDATE
                    SET value = EXCLUDED.value,
                        updated_at = now()
                    """
                ),
                {"key": key, "value": value},
            )
        logger.info("Текст '%s' обновлён администратором", key)

    def reset_text(self, key: str):
        """Удалить переопределение, вернув дефолтный текст из кода."""
        with self.Session() as s, s.begin():
            s.execute(sa.text("DELETE FROM bot_texts WHERE key = :key"), {"key": key})
        logger.info("Текст '%s' сброшен к исходному", key)

    def get_all_media(self) -> Dict[str, str]:
        """Фото блоков воронки: key -> file_id ("" = фото убрано)."""
        with self.Session() as s:
            rows = s.execute(sa.text("SELECT key, file_id FROM bot_media")).all()
        return {key: file_id for key, file_id in rows}

    def set_media(self, key: str, file_id: str):
        """Upsert фото блока. Пустой file_id означает «без фото»."""
        with self.Session() as s, s.begin():
            s.execute(
                sa.text(
                    """
                    INSERT INTO bot_media (key, file_id)
                    VALUES (:key, :file_id)
                    ON CONFLICT (key) DO UPDATE
                    SET file_id = EXCLUDED.file_id,
                        updated_at = now()
                    """
                ),
                {"key": key, "file_id": file_id},
            )
        logger.info("Фото блока '%s' обновлено администратором", key)

    def reset_media(self, key: str):
        """Удалить переопределение фото, вернув дефолт из кода."""
        with self.Session() as s, s.begin():
            s.execute(sa.text("DELETE FROM bot_media WHERE key = :key"), {"key": key})
        logger.info("Фото блока '%s' сброшено к исходному", key)

    def close(self):
        """Закрыть соединение."""
        self.engine.dispose()