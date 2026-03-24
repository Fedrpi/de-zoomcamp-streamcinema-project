SELECT
    user_id,
    film_id,
    CAST(FROM_UNIXTIME(CAST(timestamp AS BIGINT) / 1000) AS TIMESTAMP) AS event_ts,
    progress_pct,
    device,
    _ingested_at
FROM {{ source('bronze', 'view_events_raw') }}
