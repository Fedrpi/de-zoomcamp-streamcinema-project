WITH raw AS (
    SELECT * FROM {{ source('bronze', 'users_raw') }}
),

unpacked AS (
    SELECT
        op,
        ts_ms,
        _ingested_at,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.id
            WHEN op = 'd'              THEN before.id
        END AS user_id,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.email
            WHEN op = 'd'              THEN before.email
        END AS email,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.name
            WHEN op = 'd'              THEN before.name
        END AS name,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.country
            WHEN op = 'd'              THEN before.country
        END AS country,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN CAST(after.created_at AS TIMESTAMP)
            WHEN op = 'd'              THEN CAST(before.created_at AS TIMESTAMP)
        END AS created_at
    FROM raw
)

SELECT * FROM unpacked
