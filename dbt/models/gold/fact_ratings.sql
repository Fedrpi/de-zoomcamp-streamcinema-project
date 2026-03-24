{{
  config(
    materialized = 'table',
    file_format = 'iceberg',
    partition_by = {'field': 'event_date', 'data_type': 'date'}
  )
}}

SELECT
    fr.rating_sk,
    fr.stars,
    fr.event_ts,
    fr.event_date,

    -- User attributes
    du.user_id,
    du.user_sk,
    du.name         AS user_name,
    du.country      AS user_country,

    -- Film attributes
    df.film_id,
    df.film_sk,
    df.title,
    df.genre,
    df.director,
    df.country      AS film_country,
    df.release_year
FROM {{ ref('fact_ratings') }} fr
LEFT JOIN {{ ref('dim_users') }} du
    ON fr.user_sk = du.user_sk AND du.is_current = TRUE
LEFT JOIN {{ ref('dim_films') }} df
    ON fr.film_sk = df.film_sk AND df.is_current = TRUE
