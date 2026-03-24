{{
  config(
    materialized = 'table',
    file_format = 'iceberg',
    partition_by = {'field': 'event_date', 'data_type': 'date'}
  )
}}

SELECT
    fv.view_sk,
    fv.event_ts,
    fv.event_date,
    fv.progress_pct,
    fv.device,

    -- User attributes
    du.user_id,
    du.user_sk,
    du.name         AS user_name,
    du.email        AS user_email,
    du.country      AS user_country,

    -- Film attributes
    df.film_id,
    df.film_sk,
    df.title,
    df.genre,
    df.director,
    df.country      AS film_country,
    df.release_year,
    df.duration_min,
    df.rating       AS catalog_rating
FROM {{ ref('fact_views') }} fv
LEFT JOIN {{ ref('dim_users') }} du
    ON fv.user_sk = du.user_sk AND du.is_current = TRUE
LEFT JOIN {{ ref('dim_films') }} df
    ON fv.film_sk = df.film_sk AND df.is_current = TRUE
