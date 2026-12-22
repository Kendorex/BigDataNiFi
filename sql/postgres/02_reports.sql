CREATE VIEW report_products AS
WITH products AS (
    SELECT product_name, count(*) AS sales_count, sum(sale_quantity) AS units,
           sum(sale_total_price) AS revenue, avg(product_rating::double precision) AS avg_rating,
           sum(product_reviews) AS review_count
    FROM sales GROUP BY product_name
)
SELECT 'product' AS row_type, product_name, '' AS product_category,
       sales_count, units, revenue, avg_rating, review_count,
       row_number() OVER (ORDER BY units DESC, revenue DESC, product_name) AS sales_rank
FROM products
UNION ALL
SELECT 'category', '', product_category, count(*), sum(sale_quantity), sum(sale_total_price),
       NULL::double precision, NULL::bigint, NULL::bigint
FROM sales GROUP BY product_category;

CREATE VIEW report_customers AS
WITH customers AS (
    SELECT customer_email, max(concat_ws(' ', customer_first_name, customer_last_name)) AS customer_name,
           count(*) AS sales_count, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           avg(sale_total_price::double precision) AS avg_check
    FROM sales GROUP BY customer_email
)
SELECT 'customer' AS row_type, customer_email, customer_name, '' AS customer_country,
       1::bigint AS customer_count, sales_count, units, revenue, avg_check,
       row_number() OVER (ORDER BY revenue DESC, customer_email) AS spending_rank
FROM customers
UNION ALL
SELECT 'country', '', '', customer_country, count(DISTINCT customer_email),
       count(*), sum(sale_quantity), sum(sale_total_price), avg(sale_total_price::double precision), NULL::bigint
FROM sales GROUP BY customer_country;

CREATE VIEW report_time AS
WITH bounds AS (
    SELECT date_trunc('month', min(sale_date)) AS lo, date_trunc('month', max(sale_date)) AS hi FROM sales
), calendar AS (
    SELECT generate_series(lo, hi, interval '1 month') AS month_start FROM bounds
), monthly AS (
    SELECT date_trunc('month', sale_date) AS month_start, count(*) AS sales_count,
           sum(sale_quantity) AS units, sum(sale_total_price) AS revenue
    FROM sales GROUP BY date_trunc('month', sale_date)
), filled AS (
    SELECT 'month' AS row_type, extract(year FROM c.month_start)::integer AS year,
           extract(month FROM c.month_start)::integer AS month, to_char(c.month_start, 'YYYY-MM') AS period,
           coalesce(m.sales_count, 0) AS sales_count, coalesce(m.units, 0) AS units,
           coalesce(m.revenue, 0::numeric) AS revenue
    FROM calendar c LEFT JOIN monthly m USING (month_start)
), periods AS (
    SELECT * FROM filled
    UNION ALL
    SELECT 'year', year, 0, year::text, sum(sales_count), sum(units), sum(revenue) FROM filled GROUP BY year
), previous AS (
    SELECT *, lag(revenue) OVER (PARTITION BY row_type ORDER BY year, month) AS previous_revenue FROM periods
)
SELECT *, revenue::double precision / nullif(sales_count, 0) AS avg_check,
       units::double precision / nullif(sales_count, 0) AS avg_order_size,
       revenue - previous_revenue AS revenue_change,
       (revenue::double precision - previous_revenue::double precision)
           / nullif(previous_revenue::double precision, 0) * 100 AS revenue_change_pct
FROM previous;

CREATE VIEW report_stores AS
WITH stores AS (
    SELECT store_name, count(*) AS sales_count, sum(sale_quantity) AS units,
           sum(sale_total_price) AS revenue, avg(sale_total_price::double precision) AS avg_check
    FROM sales GROUP BY store_name
)
SELECT 'store' AS row_type, store_name, '' AS store_country, '' AS store_city,
       sales_count, units, revenue, avg_check,
       row_number() OVER (ORDER BY revenue DESC, store_name) AS revenue_rank
FROM stores
UNION ALL
SELECT 'location', '', store_country, store_city, count(*), sum(sale_quantity), sum(sale_total_price),
       avg(sale_total_price::double precision), NULL::bigint
FROM sales GROUP BY store_country, store_city;

CREATE VIEW report_suppliers AS
WITH suppliers AS (
    SELECT supplier_name, count(*) AS sales_count, sum(sale_quantity) AS units,
           sum(sale_total_price) AS revenue, avg(product_price::double precision) AS avg_product_price
    FROM sales GROUP BY supplier_name
)
SELECT 'supplier' AS row_type, supplier_name, '' AS supplier_country,
       sales_count, units, revenue, avg_product_price,
       row_number() OVER (ORDER BY revenue DESC, supplier_name) AS revenue_rank
FROM suppliers
UNION ALL
SELECT 'country', '', supplier_country, count(*), sum(sale_quantity), sum(sale_total_price),
       avg(product_price::double precision), NULL::bigint
FROM sales GROUP BY supplier_country;

CREATE VIEW report_quality AS
WITH products AS (
    SELECT product_name, count(*) AS sales_count, sum(sale_quantity) AS units,
           sum(sale_total_price) AS revenue, avg(product_rating::double precision) AS avg_rating,
           sum(product_reviews) AS review_count
    FROM sales GROUP BY product_name
)
SELECT p.*,
       row_number() OVER (ORDER BY avg_rating DESC, product_name) AS best_rating_rank,
       row_number() OVER (ORDER BY avg_rating, product_name) AS worst_rating_rank,
       row_number() OVER (ORDER BY review_count DESC, product_name) AS reviews_rank,
       c.rating_sales_correlation
FROM products p
CROSS JOIN (
    SELECT corr(avg_rating, units::double precision) AS rating_sales_correlation FROM products
) c;
