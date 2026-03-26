SELECT
    user_id,
    film_id,
    stars,
    CAST(timestamp AS TIMESTAMP) AS event_ts,
    _ingested_at
FROM rest.bronze.rating_events_raw
