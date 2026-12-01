

// количество узлов каждой витрины
MATCH (n:Report) UNWIND labels(n) AS label WITH label WHERE label <> 'Report'
RETURN label, count(*) AS nodes ORDER BY label;

// 1. Топ-10 продуктов по количеству
MATCH (p:ProductSales) WHERE p.quantity_rank <= 10
RETURN p.quantity_rank, p.product_name, p.category, p.total_quantity, p.total_revenue
ORDER BY p.quantity_rank;

// 1. Выручка по категориям
MATCH (p:ProductSales)
RETURN p.category, round(sum(p.total_revenue), 2) AS revenue ORDER BY revenue DESC;

// 2. Топ-10 клиентов и распределение клиентов по странам (через связи LIVES_IN)
MATCH (c:CustomerSales) WHERE c.spent_rank <= 10
RETURN c.spent_rank, c.first_name, c.last_name, c.country, c.total_spent, c.avg_check
ORDER BY c.spent_rank;
MATCH (c:CustomerSales)-[:LIVES_IN]->(k:Country)
RETURN k.name AS country, count(c) AS customers ORDER BY customers DESC LIMIT 10;

// 3. Помесячные тренды
MATCH (t:TimeSales)
RETURN t.year_month, t.orders_count, t.revenue, t.avg_order_value, t.mom_change_pct
ORDER BY t.year_month;

// 4. Топ-5 магазинов
MATCH (s:StoreSales) WHERE s.revenue_rank <= 5
RETURN s.revenue_rank, s.store_name, s.city, s.country, s.revenue ORDER BY s.revenue_rank;

// 5. Топ-5 поставщиков и выручка поставщиков по странам
MATCH (s:SupplierSales) WHERE s.revenue_rank <= 5
RETURN s.revenue_rank, s.supplier_name, s.country, s.revenue, s.avg_product_price
ORDER BY s.revenue_rank;
MATCH (s:SupplierSales)-[:LOCATED_IN]->(k:Country)
RETURN k.name AS country, count(s) AS suppliers, round(sum(s.revenue), 2) AS revenue
ORDER BY revenue DESC LIMIT 10;

// 6. Лучшие/худшие по рейтингу и корреляция рейтинга с продажами
MATCH (q:ProductQuality) WHERE q.rating_rank_desc <= 5 OR q.rating_rank_asc <= 5
RETURN q.product_name, q.rating, q.reviews_count, q.total_quantity
ORDER BY q.rating DESC, q.reviews_count DESC;
MATCH (q:ProductQuality) RETURN q.corr_rating_quantity, q.corr_rating_revenue LIMIT 1;
