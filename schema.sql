-- Схема БД телеграм-бота Korkut Ipoteka.
-- Снята с боевой базы; выполняется идемпотентно при старте (Database.init_database).

CREATE TABLE IF NOT EXISTS users (
    user_id    BIGINT PRIMARY KEY,
    username   TEXT,
    state      TEXT,
    created_at TIMESTAMP DEFAULT now(),
    updated_at TIMESTAMP DEFAULT now()
);

CREATE TABLE IF NOT EXISTS subscriptions (
    id                      BIGSERIAL PRIMARY KEY,
    user_id                 BIGINT NOT NULL,
    expires_at              TIMESTAMP NOT NULL,
    active                  BOOLEAN DEFAULT TRUE,
    cancel_requested        BOOLEAN DEFAULT FALSE,
    cancel_requested_at     TIMESTAMP,
    created_at              TIMESTAMP DEFAULT now(),
    updated_at              TIMESTAMP DEFAULT now(),
    anchor_inv_id           BIGINT,
    next_charge_at          TIMESTAMP,
    pending_inv_id          BIGINT,
    pending_amount          NUMERIC,
    pending_created_at      TIMESTAMP,
    recurring_failure_count INTEGER DEFAULT 0
);

-- Не более одной активной подписки на пользователя.
CREATE UNIQUE INDEX IF NOT EXISTS subscriptions_one_active_uq
    ON subscriptions (user_id) WHERE active = TRUE;

CREATE TABLE IF NOT EXISTS payments (
    id          BIGSERIAL PRIMARY KEY,
    user_id     BIGINT NOT NULL,
    inv_id      BIGINT,
    amount      NUMERIC(12, 2),
    currency    TEXT,
    status      TEXT,
    raw_payload JSONB,
    created_at  TIMESTAMP DEFAULT now()
);

-- Арбитр для ON CONFLICT (inv_id) в add_payment: обычный UNIQUE, не частичный.
CREATE UNIQUE INDEX IF NOT EXISTS payments_inv_id_uq ON payments (inv_id);

CREATE TABLE IF NOT EXISTS questions (
    id         BIGSERIAL PRIMARY KEY,
    user_id    BIGINT NOT NULL,
    text       TEXT,
    created_at TIMESTAMP DEFAULT now()
);

-- Источник номеров счетов Robokassa: общий для процесса бота и процесса вебхука.
-- Начинаем заведомо выше уже использованных inv_id.
CREATE SEQUENCE IF NOT EXISTS invoice_id_seq START WITH 2000000000 INCREMENT BY 1;

-- Отложенные задачи (ретаргетинг, удаление сообщений): переживают рестарт контейнера.
CREATE TABLE IF NOT EXISTS scheduled_jobs (
    id       BIGSERIAL PRIMARY KEY,
    kind     TEXT NOT NULL,
    user_id  BIGINT NOT NULL,
    run_at   TIMESTAMP NOT NULL,
    payload  JSONB,
    done_at  TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS scheduled_jobs_kind_user_uq
    ON scheduled_jobs (kind, user_id) WHERE done_at IS NULL;
CREATE INDEX IF NOT EXISTS scheduled_jobs_pending_idx
    ON scheduled_jobs (run_at) WHERE done_at IS NULL;

-- Переопределения текстов воронки (редактируются админом из Telegram,
-- /edittexts). Хранятся только изменённые ключи — если строки нет,
-- используется дефолт из DEFAULT_TEXTS в bot.py.
CREATE TABLE IF NOT EXISTS bot_texts (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TIMESTAMP DEFAULT now()
);

-- Фото к блокам воронки (/edittexts → «Заменить фото»). Храним file_id из
-- Telegram, а не сам файл. Пустой file_id = фото у блока убрано (в том числе
-- дефолтная картинка из репозитория). Нет строки — используется дефолт.
CREATE TABLE IF NOT EXISTS bot_media (
    key        TEXT PRIMARY KEY,
    file_id    TEXT NOT NULL,
    updated_at TIMESTAMP DEFAULT now()
);
