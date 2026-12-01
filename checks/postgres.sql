
-- исходная таблица: 10 000 строк из 10 файлов
SELECT source_file, count(*) FROM mock_data GROUP BY source_file ORDER BY source_file;

-- размеры таблиц звезды
SELECT 'dim_date' AS t, count(*) FROM dim_date
UNION ALL SELECT 'dim_customer', count(*) FROM dim_customer
UNION ALL SELECT 'dim_seller',   count(*) FROM dim_seller
UNION ALL SELECT 'dim_store',    count(*) FROM dim_store
UNION ALL SELECT 'dim_supplier', count(*) FROM dim_supplier
UNION ALL SELECT 'dim_product',  count(*) FROM dim_product
UNION ALL SELECT 'fact_sales',   count(*) FROM fact_sales;

-- сверка мер: сумма продаж в факте совпадает с источником
SELECT (SELECT sum(total_price) FROM fact_sales)    AS fact_revenue,
       (SELECT sum(sale_total_price) FROM mock_data) AS source_revenue,
       (SELECT sum(quantity) FROM fact_sales)       AS fact_quantity,
       (SELECT sum(sale_quantity) FROM mock_data)   AS source_quantity;

-- восстановление исходной строки через звезду (lineage по sale_key = mock_row_id)
SELECT f.sale_key, d.full_date, c.email AS customer, s.store_name, s.country AS store_country,
       p.product_name, sp.supplier_name, f.quantity, f.total_price
FROM fact_sales f
JOIN dim_date d      USING (date_key)
JOIN dim_customer c  USING (customer_key)
JOIN dim_store s     USING (store_key)
JOIN dim_product p   USING (product_key)
JOIN dim_supplier sp USING (supplier_key)
ORDER BY f.sale_key
LIMIT 5;
