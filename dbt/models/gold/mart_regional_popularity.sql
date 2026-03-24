{{
  config(
    materialized = 'table',
    file_format = 'iceberg',
    partition_by = {'field': 'view_date', 'data_type': 'date'}
  )
}}

SELECT
    fv.event_date                 AS view_date,
    du.country                    AS user_country,
    df.film_id,
    df.title,
    df.genre,
    COUNT(fv.view_sk)             AS view_count,
    COUNT(DISTINCT fv.user_sk)    AS unique_viewers,
    AVG(fv.progress_pct)          AS avg_completion_pct,
    AVG(fr.stars)                 AS avg_rating
FROM {{ ref('fact_views') }} fv
JOIN {{ ref('dim_users') }} du ON fv.user_sk = du.user_sk AND du.is_current = TRUE
JOIN {{ ref('dim_films') }} df ON fv.film_sk = df.film_sk AND df.is_current = TRUE
LEFT JOIN {{ ref('fact_ratings') }} fr
    ON fv.user_sk = fr.user_sk AND fv.film_sk = fr.film_sk
GROUP BY
    fv.event_date, du.country, df.film_id, df.title, df.genre
