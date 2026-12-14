-- Daily revenue, category revenue, observed customer revenue.
SELECT * FROM shopstream.core.gold_daily_revenue ORDER BY order_date;
SELECT * FROM shopstream.core.gold_category_performance ORDER BY revenue DESC;
SELECT * FROM shopstream.core.gold_customer_ltv ORDER BY lifetime_revenue DESC LIMIT 10;
-- Optional batch + event dataset after notebook 06 runs:
-- SELECT * FROM shopstream.core.gold_combined_daily_revenue ORDER BY order_date;
