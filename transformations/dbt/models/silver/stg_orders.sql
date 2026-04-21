{{ config(materialized='incremental', unique_key='event_id', incremental_strategy='merge', on_schema_change='sync_all_columns') }}

{% set target_date = env_var('TARGET_DATE', '') %}

WITH src AS (
    SELECT *
    FROM {{ source('bronze', 'events_bronze') }}
    WHERE event_type = 'order_created'
    {% if target_date %}
      AND CAST(event_ts AS DATE) = TO_DATE('{{ target_date }}')
    {% endif %}
    {% if is_incremental() %}
      AND ingested_at >= (
          SELECT COALESCE(MAX(ingested_at), TO_TIMESTAMP('1970-01-01 00:00:00'))
          FROM {{ this }}
      )
    {% endif %}
), ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC, ingested_at DESC) AS rn
    FROM src
)
SELECT
    event_id,
    event_ts,
    order_id,
    user_id,
    amount AS order_amount,
    currency,
    item_count,
    country,
    ingested_at
FROM ranked
WHERE rn = 1
