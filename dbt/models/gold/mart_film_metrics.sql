{{
  config(
    materialized = 'table',
    file_format = 'iceberg',
    partition_by = {'field': 'snapshot_date', 'data_type': 'date'}
  )
}}

SELECT
    f.film_sk,
    f.film_id,
    f.title,
    f.genre,
    f.director,
    f.country          AS film_country,
    f.release_year,
    f.duration_min,
    f.rating           AS catalog_rating,
    COUNT(fv.view_sk)             AS view_count,
    AVG(fv.progress_pct)          AS avg_completion_pct,
    COUNT(DISTINCT fv.user_sk)    AS unique_viewers,
    AVG(fr.stars)                 AS avg_rating,
    COUNT(fr.rating_sk)           AS rating_count,
    MAX(fr.event_ts)              AS latest_rating_ts,
    CURRENT_DATE()                AS snapshot_date
FROM {{ ref('dim_films') }} f
LEFT JOIN {{ ref('fact_views') }} fv  ON f.film_sk = fv.film_sk
LEFT JOIN {{ ref('fact_ratings') }} fr ON f.film_sk = fr.film_sk
WHERE f.is_current = TRUE
GROUP BY
    f.film_sk, f.film_id, f.title, f.genre, f.director,
    f.country, f.release_year, f.duration_min, f.rating
