
SELECT name, total_rows FROM system.tables WHERE database = 'reports' ORDER BY name;

-- 1. Продукты: топ-10 по количеству проданных единиц
SELECT quantity_rank, product_key, product_name, category, total_quantity, total_revenue
FROM report_product_sales ORDER BY quantity_rank LIMIT 10;

-- 1. Продукты: выручка по категориям
SELECT category, any(category_revenue) AS category_revenue, sum(total_revenue) AS check_sum,
       any(category_quantity) AS category_quantity
FROM report_product_sales GROUP BY category ORDER BY category_revenue DESC;

-- 1. Продукты: средний рейтинг и число отзывов
SELECT product_key, product_name, avg_rating, reviews_count
FROM report_product_sales ORDER BY reviews_count DESC LIMIT 5;

-- 2. Клиенты: топ-10 по сумме покупок
SELECT spent_rank, first_name, last_name, country, total_spent, orders_count, avg_check
FROM report_customer_sales ORDER BY spent_rank LIMIT 10;

-- 2. Клиенты: распределение по странам
SELECT country, any(country_customers) AS customers, any(country_total_spent) AS spent
FROM report_customer_sales GROUP BY country ORDER BY customers DESC LIMIT 10;

-- 3. Время: помесячные тренды, сравнение периодов, средний заказ
SELECT year_month, orders_count, revenue, avg_order_value, prev_month_revenue, mom_change_pct,
       quarter_revenue, ytd_revenue, share_of_year_pct
FROM report_time_sales ORDER BY year_month;

-- 3. Время: годовой итог
SELECT year, any(year_revenue) AS year_revenue, any(year_orders) AS year_orders,
       any(year_avg_order_value) AS year_avg_order_value
FROM report_time_sales GROUP BY year ORDER BY year;

-- 4. Магазины: топ-5 по выручке
SELECT revenue_rank, store_name, city, country, revenue, avg_check
FROM report_store_sales ORDER BY revenue_rank LIMIT 5;

-- 4. Магазины: распределение продаж по странам
SELECT country, any(country_stores) AS stores, any(country_orders) AS orders,
       any(country_revenue) AS revenue
FROM report_store_sales GROUP BY country ORDER BY revenue DESC LIMIT 10;

-- 5. Поставщики: топ-5 по выручке и средняя цена товаров
SELECT revenue_rank, supplier_name, country, revenue, avg_product_price, products_count
FROM report_supplier_sales ORDER BY revenue_rank LIMIT 5;

-- 5. Поставщики: распределение продаж по странам
SELECT country, any(country_suppliers) AS suppliers, any(country_quantity) AS quantity,
       any(country_revenue) AS revenue
FROM report_supplier_sales GROUP BY country ORDER BY revenue DESC LIMIT 10;

-- 6. Качество: лучшие и худшие по рейтингу
SELECT * FROM (
    SELECT 'top' AS kind, rating_rank_desc AS pos, product_key, product_name, rating,
           reviews_count, total_quantity
    FROM report_product_quality WHERE rating_rank_desc <= 5
    UNION ALL
    SELECT 'bottom', rating_rank_asc, product_key, product_name, rating,
           reviews_count, total_quantity
    FROM report_product_quality WHERE rating_rank_asc <= 5
) ORDER BY kind DESC, pos;

-- 6. Качество: корреляция рейтинга и объёма продаж; самые обсуждаемые товары
SELECT any(corr_rating_quantity), any(corr_rating_revenue), any(corr_reviews_quantity),
       corr(rating, toFloat64(total_quantity)) AS recomputed
FROM report_product_quality;

SELECT reviews_rank, product_name, reviews_count, rating
FROM report_product_quality ORDER BY reviews_rank LIMIT 10;
