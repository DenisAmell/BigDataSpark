-- Проверка витрин в Cassandra (keyspace reports).
-- docker compose exec cassandra cqlsh -f /checks/cassandra.cql
-- Рейтинги хранятся колонками *_rank, поэтому топы читаются фильтром по рангу.

USE reports;
DESCRIBE TABLES;

-- 1. Топ-10 продуктов по количеству
SELECT quantity_rank, product_key, product_name, category, total_quantity, total_revenue
FROM report_product_sales WHERE quantity_rank <= 10 ALLOW FILTERING;

-- 1. Выручка категории (значение одинаково у всех продуктов категории)
SELECT category, category_revenue, category_quantity
FROM report_product_sales WHERE product_key IN (1, 2, 3, 4, 5, 6);

-- 2. Топ-10 клиентов по сумме покупок
SELECT spent_rank, first_name, last_name, country, total_spent, avg_check
FROM report_customer_sales WHERE spent_rank <= 10 ALLOW FILTERING;

-- 2. Клиенты из страны (распределение по странам — колонка country_customers)
SELECT country, country_customers, country_total_spent
FROM report_customer_sales WHERE country = 'Russia' LIMIT 1 ALLOW FILTERING;

-- 3. Месячные тренды за 2021 год (партиция year, кластеризация по month)
SELECT year, month, orders_count, revenue, avg_order_value, mom_change_pct, ytd_revenue
FROM report_time_sales WHERE year = 2021;

-- 4. Топ-5 магазинов по выручке
SELECT revenue_rank, store_name, city, country, revenue, avg_check, country_revenue
FROM report_store_sales WHERE revenue_rank <= 5 ALLOW FILTERING;

-- 5. Топ-5 поставщиков по выручке
SELECT revenue_rank, supplier_name, country, revenue, avg_product_price, country_revenue
FROM report_supplier_sales WHERE revenue_rank <= 5 ALLOW FILTERING;

-- 6. Лучшие и худшие продукты по рейтингу, корреляция рейтинга и продаж
SELECT rating_rank_desc, product_name, rating, reviews_count, total_quantity, corr_rating_quantity
FROM report_product_quality WHERE rating_rank_desc <= 5 ALLOW FILTERING;
SELECT rating_rank_asc, product_name, rating, reviews_count, total_quantity
FROM report_product_quality WHERE rating_rank_asc <= 5 ALLOW FILTERING;
SELECT reviews_rank, product_name, reviews_count, rating
FROM report_product_quality WHERE reviews_rank <= 10 ALLOW FILTERING;
