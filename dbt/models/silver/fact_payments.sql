{{
  config(
    materialized = 'incremental',
    file_format = 'iceberg',
    incremental_strategy = 'append',
    partition_by = {'field': 'payment_date', 'data_type': 'date'}
  )
}}

WITH events AS (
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
    FROM {{ ref('stg_payments') }}
    WHERE op IN ('c', 'r')
    {% if is_incremental() %}
      AND _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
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
    LEFT JOIN {{ ref('dim_subscriptions') }} d_subs
        ON e.user_id = d_subs.user_id AND d_subs.is_current = TRUE
)

SELECT * FROM enriched
