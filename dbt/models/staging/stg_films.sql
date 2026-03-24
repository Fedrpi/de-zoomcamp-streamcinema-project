WITH raw AS (
    SELECT * FROM {{ source('bronze', 'films_raw') }}
),

unpacked AS (
    SELECT
        op,
        ts_ms,
        _ingested_at,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.id
            WHEN op = 'd'              THEN before.id
        END AS film_id,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.title
            WHEN op = 'd'              THEN before.title
        END AS title,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.genre
            WHEN op = 'd'              THEN before.genre
        END AS genre,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.director
            WHEN op = 'd'              THEN before.director
        END AS director,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.cast
            WHEN op = 'd'              THEN before.cast
        END AS cast_members,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.country
            WHEN op = 'd'              THEN before.country
        END AS country,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.year
            WHEN op = 'd'              THEN before.year
        END AS release_year,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.duration_min
            WHEN op = 'd'              THEN before.duration_min
        END AS duration_min,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.rating
            WHEN op = 'd'              THEN before.rating
        END AS rating,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.description
            WHEN op = 'd'              THEN before.description
        END AS description
    FROM raw
)

SELECT * FROM unpacked
