{{ config(materialized='incremental', unique_key='order_event_id', incremental_strategy='merge', on_schema_change='sync_all_columns') }}

{% set target_date = env_var('TARGET_DATE', '') %}

WITH orders_ranked AS (
    SELECT *
    FROM {{ ref('stg_orders') }}
    {% if target_date %}
      WHERE CAST(event_ts AS DATE) = TO_DATE('{{ target_date }}')
    {% elif is_incremental() %}
      WHERE ingested_at >= (
          SELECT COALESCE(MAX(order_ts), TO_TIMESTAMP('1970-01-01 00:00:00'))
          FROM {{ this }}
      )
    {% endif %}
), orders AS (
    SELECT *
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY event_ts DESC, ingested_at DESC, event_id DESC) AS rn
        FROM orders_ranked
    ) deduped_orders
    WHERE rn = 1
), payments_ranked AS (
    SELECT
        p.*,
        ROW_NUMBER() OVER (PARTITION BY p.order_id ORDER BY p.event_ts DESC) AS rn
    FROM {{ ref('stg_payments') }} p
), latest_payments AS (
    SELECT *
    FROM payments_ranked
    WHERE rn = 1
)
SELECT
    o.event_id AS order_event_id,
    o.order_id,
    o.event_ts AS order_ts,
    o.user_id,
    o.order_amount,
    o.currency,
    o.country,
    lp.payment_id,
    lp.event_ts AS payment_ts,
    lp.payment_status,
    lp.payment_method,
    COALESCE(lp.payment_amount, 0) AS payment_amount,
    CASE WHEN lp.payment_status = 'success' THEN TRUE ELSE FALSE END AS is_paid
FROM orders o
LEFT JOIN latest_payments lp ON o.order_id = lp.order_id
