{{
  config(
    materialized = 'incremental',
    file_format = 'iceberg',
    incremental_strategy = 'merge',
    unique_key = 'film_sk',
    tblproperties = {
      'format-version': '2',
      'write.merge.mode': 'merge-on-read'
    }
  )
}}

WITH source AS (
    SELECT * FROM {{ ref('stg_films') }}
),

-- Rows that should close existing dimension records (updates + deletes)
to_close AS (
    SELECT
        s.film_id,
        TO_TIMESTAMP(s.ts_ms / 1000) AS close_ts
    FROM source s
    WHERE s.op IN ('u', 'd')
    {% if is_incremental() %}
      AND s._ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
),

-- New dimension rows to insert (inserts + updates produce a new version)
new_versions AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['film_id', 'ts_ms']) }} AS film_sk,
        film_id,
        title,
        genre,
        director,
        cast_members,
        country,
        release_year,
        duration_min,
        rating,
        description,
        TO_TIMESTAMP(ts_ms / 1000) AS valid_from,
        CAST(NULL AS TIMESTAMP) AS valid_to,
        TRUE AS is_current,
        _ingested_at
    FROM source
    WHERE op IN ('c', 'r', 'u')
    {% if is_incremental() %}
      AND _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
),

-- MERGE source: union closed records (update existing) + new versions (insert)
-- The NULL-key trick: new_versions get NULL film_sk so they always INSERT, never UPDATE
merge_source AS (
    {% if is_incremental() %}
    -- Updates to existing rows: match on film_sk, set is_current=false, valid_to=close_ts
    SELECT
        d.film_sk,
        d.film_id,
        d.title,
        d.genre,
        d.director,
        d.cast_members,
        d.country,
        d.release_year,
        d.duration_min,
        d.rating,
        d.description,
        d.valid_from,
        c.close_ts AS valid_to,
        FALSE AS is_current,
        d._ingested_at
    FROM {{ this }} d
    JOIN to_close c ON d.film_id = c.film_id AND d.is_current = TRUE

    UNION ALL
    {% endif %}

    -- New version rows: NULL key forces INSERT
    SELECT
        CAST(NULL AS STRING) AS film_sk,
        film_id,
        title,
        genre,
        director,
        cast_members,
        country,
        release_year,
        duration_min,
        rating,
        description,
        valid_from,
        valid_to,
        is_current,
        _ingested_at
    FROM new_versions
)

SELECT * FROM merge_source
