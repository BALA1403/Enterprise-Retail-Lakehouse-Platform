-- ============================================================
-- 07 - Dashboard Queries
-- Paste each block into a Databricks SQL query and add to a
-- Dashboard. All read from the Gold layer only.
-- ============================================================

-- 1. Revenue trend (daily, by category) -- line/area chart
SELECT order_date, category, total_revenue, order_count
FROM retail_lakehouse.gold.daily_revenue
ORDER BY order_date;

-- 2. Top 10 products by revenue -- bar chart
SELECT product_name, category, total_revenue, units_sold
FROM retail_lakehouse.gold.top_products
ORDER BY total_revenue DESC
LIMIT 10;

-- 3. Customer Lifetime Value leaderboard -- table
SELECT first_name, last_name, loyalty_tier, total_orders, lifetime_value
FROM retail_lakehouse.gold.customer_lifetime_value
ORDER BY lifetime_value DESC
LIMIT 25;

-- 4. Inventory health -- table + counter for items needing reorder
SELECT product_name, warehouse, stock_qty, reorder_threshold, below_reorder_threshold
FROM retail_lakehouse.gold.inventory_health
WHERE below_reorder_threshold = true
ORDER BY stock_qty ASC;

SELECT COUNT(*) AS products_needing_reorder
FROM retail_lakehouse.gold.inventory_health
WHERE below_reorder_threshold = true;

-- 5. 7-day rolling sales trend -- line chart
SELECT order_date, daily_revenue, rolling_7day_revenue
FROM retail_lakehouse.gold.sales_trend
ORDER BY order_date;

-- 6. Clickstream engagement by window -- stacked area / bar chart
SELECT window_start, event_type, event_count, unique_customers
FROM retail_lakehouse.gold.clickstream_windowed
ORDER BY window_start DESC
LIMIT 200;

-- 7. Funnel-style summary: views -> add-to-cart -> checkout
SELECT
  event_type,
  SUM(event_count) AS total_events,
  SUM(unique_customers) AS total_unique_customers
FROM retail_lakehouse.gold.clickstream_windowed
GROUP BY event_type
ORDER BY total_events DESC;
