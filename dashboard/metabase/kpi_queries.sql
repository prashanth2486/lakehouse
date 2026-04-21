-- Query 1: Daily KPI trend
SELECT
  event_date,
  orders_created,
  gross_revenue,
  avg_order_value,
  payment_success_rate,
  page_views,
  unique_sessions,
  session_to_order_rate
FROM lakehouse.silver_gold.kpi_daily
ORDER BY event_date DESC;

-- Query 2: Revenue vs conversion
SELECT
  event_date,
  gross_revenue,
  payment_success_rate,
  session_to_order_rate
FROM lakehouse.silver_gold.kpi_daily
ORDER BY event_date DESC;

-- Query 3: Order and traffic overview
SELECT
  event_date,
  orders_created,
  paid_orders,
  page_views,
  unique_sessions
FROM lakehouse.silver_gold.kpi_daily
ORDER BY event_date DESC;
