{{
  config(
    materialized = 'table',
    file_format = 'iceberg',
    partition_by = ['payment_date']
  )
}}

WITH raw AS (
    SELECT
        payment_id,
        user_id,
        amount,
        currency,
        paid_at,
        status,
        _ingested_at
    FROM {{ ref('stg_payments') }}
    WHERE op IN ('c', 'r')
),

-- Deduplicate Bronze duplicates: keep the latest ingested row per natural key
ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY payment_id
            ORDER BY _ingested_at DESC
        ) AS rn
    FROM raw
),

deduped AS (
    SELECT payment_id, user_id, amount, currency, paid_at, status, _ingested_at
    FROM ranked
    WHERE rn = 1
),

events AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['payment_id', 'paid_at']) }} AS payment_sk,
        payment_id,
        user_id,
        amount,
        currency,
        paid_at,
        DATE(paid_at) AS payment_date,
        status,
        _ingested_at
    FROM deduped
),

-- One current subscription per user (payments have no subscription_id FK)
current_subs AS (
    SELECT user_id, subscription_sk,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY valid_from DESC) AS rn
    FROM {{ ref('dim_subscriptions') }}
    WHERE is_current = TRUE
),

-- Surrogate key lookups to current dimension rows
enriched AS (
    SELECT
        e.payment_sk,
        d_users.user_sk,
        d_subs.subscription_sk,
        e.payment_id,
        e.amount,
        e.currency,
        e.paid_at,
        e.payment_date,
        e.status,
        e._ingested_at
    FROM events e
    LEFT JOIN {{ ref('dim_users') }} d_users
        ON e.user_id = d_users.user_id AND d_users.is_current = TRUE
    LEFT JOIN current_subs d_subs
        ON e.user_id = d_subs.user_id AND d_subs.rn = 1
)

SELECT * FROM enriched
