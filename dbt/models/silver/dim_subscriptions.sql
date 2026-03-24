{{
  config(
    materialized = 'incremental',
    file_format = 'iceberg',
    incremental_strategy = 'merge',
    unique_key = 'subscription_sk',
    tblproperties = {
      'format-version': '2',
      'write.merge.mode': 'merge-on-read'
    }
  )
}}

WITH source AS (
    SELECT * FROM {{ ref('stg_subscriptions') }}
),

-- Rows that should close existing dimension records (updates + deletes)
to_close AS (
    SELECT
        s.subscription_id,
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
        {{ dbt_utils.generate_surrogate_key(['subscription_id', 'ts_ms']) }} AS subscription_sk,
        subscription_id,
        user_id,
        tier,
        start_date,
        end_date,
        status,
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
-- The NULL-key trick: new_versions get NULL subscription_sk so they always INSERT, never UPDATE
merge_source AS (
    {% if is_incremental() %}
    -- Updates to existing rows: match on subscription_sk, set is_current=false, valid_to=close_ts
    SELECT
        d.subscription_sk,
        d.subscription_id,
        d.user_id,
        d.tier,
        d.start_date,
        d.end_date,
        d.status,
        d.valid_from,
        c.close_ts AS valid_to,
        FALSE AS is_current,
        d._ingested_at
    FROM {{ this }} d
    JOIN to_close c ON d.subscription_id = c.subscription_id AND d.is_current = TRUE

    UNION ALL
    {% endif %}

    -- New version rows: NULL key forces INSERT
    SELECT
        CAST(NULL AS STRING) AS subscription_sk,
        subscription_id,
        user_id,
        tier,
        start_date,
        end_date,
        status,
        valid_from,
        valid_to,
        is_current,
        _ingested_at
    FROM new_versions
)

SELECT * FROM merge_source
