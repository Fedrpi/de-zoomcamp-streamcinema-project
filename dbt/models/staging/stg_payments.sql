WITH raw AS (
    SELECT * FROM {{ source('bronze', 'payments_raw') }}
),

unpacked AS (
    SELECT
        op,
        ts_ms,
        _ingested_at,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.id
            WHEN op = 'd'              THEN before.id
        END AS payment_id,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.user_id
            WHEN op = 'd'              THEN before.user_id
        END AS user_id,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN CAST(after.amount AS DOUBLE)
            WHEN op = 'd'              THEN CAST(before.amount AS DOUBLE)
        END AS amount,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.currency
            WHEN op = 'd'              THEN before.currency
        END AS currency,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN CAST(after.paid_at AS TIMESTAMP)
            WHEN op = 'd'              THEN CAST(before.paid_at AS TIMESTAMP)
        END AS paid_at,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.status
            WHEN op = 'd'              THEN before.status
        END AS status
    FROM raw
)

SELECT * FROM unpacked
