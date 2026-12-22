SELECT count(*) AS sales, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue FROM sales;

SELECT source_file, count(*) AS sales FROM raw_sales GROUP BY source_file ORDER BY source_file;

SELECT product_name, units, revenue, sales_rank FROM report_products
WHERE row_type = 'product' AND sales_rank <= 10 ORDER BY sales_rank;

SELECT customer_email, revenue, avg_check FROM report_customers
WHERE row_type = 'customer' AND spending_rank <= 10 ORDER BY spending_rank;

SELECT period, revenue, previous_revenue, revenue_change_pct, avg_order_size
FROM report_time WHERE row_type = 'month' ORDER BY period;

SELECT store_name, revenue, avg_check FROM report_stores
WHERE row_type = 'store' AND revenue_rank <= 5 ORDER BY revenue_rank;

SELECT supplier_name, revenue, avg_product_price FROM report_suppliers
WHERE row_type = 'supplier' AND revenue_rank <= 5 ORDER BY revenue_rank;

SELECT product_name, avg_rating, review_count, rating_sales_correlation FROM report_quality;

DO $$
BEGIN
    IF (SELECT count(*) <> 10000 OR sum(sale_quantity) <> 54623
               OR sum(sale_total_price) <> 2529852.12 FROM sales) THEN
        RAISE EXCEPTION 'Invalid sales totals';
    END IF;
    RAISE NOTICE 'OK: 10000 sales, 54623 units, revenue 2529852.12';
END $$;
