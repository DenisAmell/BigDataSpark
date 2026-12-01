

db = db.getSiblingDB("reports");
const show = (title, cursor) => { print(`\n=== ${title}`); printjson(cursor.toArray ? cursor.toArray() : cursor); };

db.getCollectionNames().sort().forEach(c => print(`${c}: ${db[c].countDocuments()}`));

// 1. Топ-10 продуктов по количеству и выручка по категориям
show("Top-10 products by quantity", db.report_product_sales
  .find({}, { _id: 0, quantity_rank: 1, product_name: 1, category: 1, total_quantity: 1, total_revenue: 1 })
  .sort({ quantity_rank: 1 }).limit(10));
show("Revenue by category", db.report_product_sales.aggregate([
  { $group: { _id: "$category", revenue: { $sum: "$total_revenue" }, quantity: { $sum: "$total_quantity" } } },
  { $sort: { revenue: -1 } }]));

// 2. Топ-10 клиентов и распределение по странам
show("Top-10 customers", db.report_customer_sales
  .find({}, { _id: 0, spent_rank: 1, first_name: 1, last_name: 1, country: 1, total_spent: 1, avg_check: 1 })
  .sort({ spent_rank: 1 }).limit(10));
show("Customers by country", db.report_customer_sales.aggregate([
  { $group: { _id: "$country", customers: { $sum: 1 }, spent: { $sum: "$total_spent" } } },
  { $sort: { customers: -1 } }, { $limit: 10 }]));

// 3. Тренды по месяцам
show("Monthly trends", db.report_time_sales
  .find({}, { _id: 1, revenue: 1, orders_count: 1, avg_order_value: 1, mom_change_pct: 1, ytd_revenue: 1 })
  .sort({ _id: 1 }));

// 4. Топ-5 магазинов и продажи по странам
show("Top-5 stores", db.report_store_sales
  .find({}, { _id: 0, revenue_rank: 1, store_name: 1, city: 1, country: 1, revenue: 1, avg_check: 1 })
  .sort({ revenue_rank: 1 }).limit(5));
show("Store sales by country", db.report_store_sales.aggregate([
  { $group: { _id: "$country", revenue: { $sum: "$revenue" }, orders: { $sum: "$orders_count" } } },
  { $sort: { revenue: -1 } }, { $limit: 10 }]));

// 5. Топ-5 поставщиков
show("Top-5 suppliers", db.report_supplier_sales
  .find({}, { _id: 0, revenue_rank: 1, supplier_name: 1, country: 1, revenue: 1, avg_product_price: 1 })
  .sort({ revenue_rank: 1 }).limit(5));

// 6. Качество продукции
show("Best rated", db.report_product_quality
  .find({}, { _id: 0, product_name: 1, rating: 1, reviews_count: 1, total_quantity: 1 })
  .sort({ rating_rank_desc: 1 }).limit(5));
show("Worst rated", db.report_product_quality
  .find({}, { _id: 0, product_name: 1, rating: 1, reviews_count: 1, total_quantity: 1 })
  .sort({ rating_rank_asc: 1 }).limit(5));
show("Rating vs sales correlation", db.report_product_quality
  .find({}, { _id: 0, corr_rating_quantity: 1, corr_rating_revenue: 1, corr_reviews_quantity: 1 }).limit(1));
