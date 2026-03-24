{{
  config(
    materialized = 'incremental',
    file_format = 'iceberg',
    incremental_strategy = 'append',
    partition_by = {'field': 'event_date', 'data_type': 'date'}
  )
}}

WITH events AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['user_id', 'film_id', 'event_ts']) }} AS rating_sk,
        user_id,
        film_id,
        stars,
        event_ts,
        DATE(event_ts) AS event_date,
        _ingested_at
    FROM {{ ref('stg_rating_events') }}
    {% if is_incremental() %}
    WHERE _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
),

-- Surrogate key lookups to current dimension rows
enriched AS (
    SELECT
        e.rating_sk,
        d_users.user_sk,
        d_films.film_sk,
        e.stars,
        e.event_ts,
        e.event_date,
        e._ingested_at
    FROM events e
    LEFT JOIN {{ ref('dim_users') }} d_users
        ON e.user_id = d_users.user_id AND d_users.is_current = TRUE
    LEFT JOIN {{ ref('dim_films') }} d_films
        ON e.film_id = d_films.film_id AND d_films.is_current = TRUE
)

SELECT * FROM enriched
