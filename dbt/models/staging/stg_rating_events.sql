SELECT
    user_id,
    film_id,
    stars,
    CAST(FROM_UNIXTIME(CAST(timestamp AS BIGINT) / 1000) AS TIMESTAMP) AS event_ts,
    _ingested_at
FROM {{ source('bronze', 'rating_events_raw') }}
