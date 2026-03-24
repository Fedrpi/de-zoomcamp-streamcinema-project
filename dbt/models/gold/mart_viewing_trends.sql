{{
  config(
    materialized = 'table',
    file_format = 'iceberg',
    partition_by = {'field': 'view_date', 'data_type': 'date'}
  )
}}

SELECT
    fv.event_date                 AS view_date,
    df.genre,
    fv.device,
    COUNT(fv.view_sk)             AS view_count,
    COUNT(DISTINCT fv.user_sk)    AS unique_viewers,
    AVG(fv.progress_pct)          AS avg_completion_pct,
    COUNT(DISTINCT df.film_sk)    AS films_watched
FROM {{ ref('fact_views') }} fv
JOIN {{ ref('dim_films') }} df ON fv.film_sk = df.film_sk AND df.is_current = TRUE
GROUP BY
    fv.event_date, df.genre, fv.device
