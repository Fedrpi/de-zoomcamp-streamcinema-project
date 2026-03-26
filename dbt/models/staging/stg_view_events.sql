SELECT
    user_id,
    film_id,
    CAST(timestamp AS TIMESTAMP) AS event_ts,
    progress_pct,
    device,
    _ingested_at
FROM rest.bronze.view_events_raw
