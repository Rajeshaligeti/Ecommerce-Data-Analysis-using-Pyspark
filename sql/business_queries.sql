-- Spark SQL Analytical Queries for E-Commerce Data Analytics
-- Temporary views expected: enriched_orders, cleaned_customers, cleaned_products

-- name: monthly_revenue
SELECT
    order_month,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units_sold,
    ROUND(SUM(gross_revenue), 2) AS gross_revenue,
    ROUND(SUM(discount_amount), 2) AS total_discount,
    ROUND(SUM(net_revenue), 2) AS net_revenue,
    ROUND(SUM(profit), 2) AS total_profit
FROM enriched_orders
WHERE is_realized = TRUE
GROUP BY order_month
ORDER BY order_month ASC;

-- name: category_performance
SELECT
    category,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units_sold,
    ROUND(SUM(net_revenue), 2) AS net_revenue,
    ROUND(SUM(profit), 2) AS total_profit,
    ROUND(
        CASE WHEN SUM(net_revenue) > 0 THEN (SUM(profit) / SUM(net_revenue)) * 100.0 ELSE 0.0 END,
        2
    ) AS profit_margin_pct
FROM enriched_orders
WHERE is_realized = TRUE
GROUP BY category
ORDER BY net_revenue DESC;

-- name: regional_performance
SELECT
    region,
    COUNT(DISTINCT customer_id) AS active_customers,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units_sold,
    ROUND(SUM(net_revenue), 2) AS net_revenue,
    ROUND(SUM(profit), 2) AS total_profit,
    ROUND(AVG(net_revenue), 2) AS avg_order_value
FROM enriched_orders
WHERE is_realized = TRUE
GROUP BY region
ORDER BY net_revenue DESC;

-- name: top_selling_products
SELECT
    product_id,
    product_name,
    category,
    subcategory,
    COUNT(DISTINCT order_id) AS order_count,
    SUM(quantity) AS total_units_sold,
    ROUND(SUM(net_revenue), 2) AS net_revenue,
    ROUND(SUM(profit), 2) AS total_profit
FROM enriched_orders
WHERE is_realized = TRUE
GROUP BY product_id, product_name, category, subcategory
ORDER BY net_revenue DESC
LIMIT 10;

-- name: customer_spending
SELECT
    customer_id,
    customer_name,
    city,
    region,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_units_bought,
    ROUND(SUM(net_revenue), 2) AS total_spend,
    ROUND(AVG(net_revenue), 2) AS avg_order_value,
    MAX(order_date) AS last_order_date
FROM enriched_orders
WHERE is_realized = TRUE
GROUP BY customer_id, customer_name, city, region
ORDER BY total_spend DESC
LIMIT 25;

-- name: profit_analysis
SELECT
    order_year,
    category,
    ROUND(SUM(gross_revenue), 2) AS gross_revenue,
    ROUND(SUM(discount_amount), 2) AS discount_given,
    ROUND(SUM(net_revenue), 2) AS net_revenue,
    ROUND(SUM(total_cost), 2) AS total_cost,
    ROUND(SUM(profit), 2) AS total_profit,
    ROUND(
        CASE WHEN SUM(net_revenue) > 0 THEN (SUM(profit) / SUM(net_revenue)) * 100.0 ELSE 0.0 END,
        2
    ) AS profit_margin_pct
FROM enriched_orders
WHERE is_realized = TRUE
GROUP BY order_year, category
ORDER BY order_year ASC, total_profit DESC;
