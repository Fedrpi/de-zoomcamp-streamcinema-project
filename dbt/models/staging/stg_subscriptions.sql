WITH raw AS (
    SELECT * FROM {{ source('bronze', 'subscriptions_raw') }}
),

unpacked AS (
    SELECT
        op,
        ts_ms,
        _ingested_at,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.id
            WHEN op = 'd'              THEN before.id
        END AS subscription_id,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.user_id
            WHEN op = 'd'              THEN before.user_id
        END AS user_id,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.tier
            WHEN op = 'd'              THEN before.tier
        END AS tier,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN CAST(after.start_date AS DATE)
            WHEN op = 'd'              THEN CAST(before.start_date AS DATE)
        END AS start_date,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN CAST(after.end_date AS DATE)
            WHEN op = 'd'              THEN CAST(before.end_date AS DATE)
        END AS end_date,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.status
            WHEN op = 'd'              THEN before.status
        END AS status
    FROM raw
)

SELECT * FROM unpacked
