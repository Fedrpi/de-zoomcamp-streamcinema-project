-- Seed data tables for StreamCinema (Phase 2)
-- Runs after 01-init.sql alphabetically
-- Tables land in the streamcinema DB (POSTGRES_DB from .env)

\connect streamcinema

CREATE TABLE IF NOT EXISTS users (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    email       TEXT        NOT NULL UNIQUE,
    name        TEXT        NOT NULL,
    country     TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS subscriptions (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID        NOT NULL REFERENCES users(id),
    tier        TEXT        NOT NULL,    -- 'free', 'basic', 'premium'
    start_date  DATE        NOT NULL,
    end_date    DATE,
    status      TEXT        NOT NULL     -- 'active', 'cancelled', 'expired'
);

CREATE TABLE IF NOT EXISTS payments (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID        NOT NULL REFERENCES users(id),
    amount      NUMERIC(10,2) NOT NULL,
    currency    TEXT        NOT NULL,
    paid_at     TIMESTAMPTZ NOT NULL,
    status      TEXT        NOT NULL     -- 'completed', 'failed', 'refunded'
);

-- Grant SELECT to debezium user for CDC (Phase 3)
GRANT SELECT ON users, subscriptions, payments TO debezium;
