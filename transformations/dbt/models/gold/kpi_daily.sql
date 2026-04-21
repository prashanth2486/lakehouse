{{ config(materialized='incremental', unique_key='event_date', incremental_strategy='merge', on_schema_change='sync_all_columns') }}

{% set target_date = env_var('TARGET_DATE', '') %}

WITH order_facts AS (
    SELECT *
    FROM {{ ref('fct_order_payments') }}
), clicks AS (
    SELECT *
    FROM {{ ref('stg_clickstream') }}
), order_metrics AS (
    SELECT
        CAST(order_ts AS DATE) AS event_date,
        COUNT(*) AS orders_created,
        SUM(order_amount) AS gross_revenue,
        AVG(order_amount) AS avg_order_value,
        SUM(CASE WHEN is_paid THEN 1 ELSE 0 END) AS paid_orders,
        AVG(CASE WHEN is_paid THEN 1.0 ELSE 0.0 END) AS payment_success_rate
    FROM order_facts
    {% if target_date %}
    WHERE CAST(order_ts AS DATE) = TO_DATE('{{ target_date }}')
    {% elif is_incremental() %}
    WHERE CAST(order_ts AS DATE) >= (
        SELECT COALESCE(MAX(event_date), TO_DATE('1970-01-01'))
        FROM {{ this }}
    )
    {% endif %}
    GROUP BY CAST(order_ts AS DATE)
), click_metrics AS (
    SELECT
        CAST(event_ts AS DATE) AS event_date,
        COUNT(*) AS page_views,
        COUNT(DISTINCT session_id) AS unique_sessions
    FROM clicks
    {% if target_date %}
    WHERE CAST(event_ts AS DATE) = TO_DATE('{{ target_date }}')
    {% elif is_incremental() %}
    WHERE CAST(event_ts AS DATE) >= (
        SELECT COALESCE(MAX(event_date), TO_DATE('1970-01-01'))
        FROM {{ this }}
    )
    {% endif %}
    GROUP BY CAST(event_ts AS DATE)
)
SELECT
    COALESCE(o.event_date, c.event_date) AS event_date,
    COALESCE(o.orders_created, 0) AS orders_created,
    ROUND(COALESCE(o.gross_revenue, 0), 2) AS gross_revenue,
    ROUND(COALESCE(o.avg_order_value, 0), 2) AS avg_order_value,
    COALESCE(o.paid_orders, 0) AS paid_orders,
    COALESCE(o.payment_success_rate, 0.0) AS payment_success_rate,
    COALESCE(c.page_views, 0) AS page_views,
    COALESCE(c.unique_sessions, 0) AS unique_sessions,
    CASE
        WHEN COALESCE(c.unique_sessions, 0) = 0 THEN 0.0
        ELSE COALESCE(o.orders_created, 0) / c.unique_sessions
    END AS session_to_order_rate
FROM order_metrics o
FULL OUTER JOIN click_metrics c ON o.event_date = c.event_date
