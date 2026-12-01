
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


@dataclass
class Report:
    name: str              # имя таблицы / коллекции / метки
    df: DataFrame
    key: str               # уникальный ключ строки витрины
    description: str
    # Cassandra: partition key и clustering columns
    cassandra_partition: list[str] = field(default_factory=list)
    cassandra_clustering: list[str] = field(default_factory=list)
    # Valkey: метрики, по которым строятся отсортированные множества (ZSET)
    rankings: list[str] = field(default_factory=list)
    neo4j_label: str = ""


def money(col) -> F.Column:
    return F.round(F.col(col) if isinstance(col, str) else col, 2).cast("double")


def sales_facts(star: dict[str, DataFrame]) -> DataFrame:
    f = star["fact_sales"]
    return f.select("sale_key", "date_key", "customer_key", "product_key", "store_key",
                    "supplier_key", "quantity",
                    F.col("unit_price").cast("double").alias("unit_price"),
                    F.col("total_price").cast("double").alias("total_price"))


def agg_sales(df: DataFrame, *keys: str) -> DataFrame:
    return df.groupBy(*keys).agg(
        F.count("*").alias("orders_count"),
        F.sum("quantity").cast("long").alias("total_quantity"),
        F.sum("total_price").alias("total_revenue"),
    )


def rank_by(*cols) -> F.Column:
    """Плотная нумерация 1..N (row_number) по убыванию метрик."""
    return F.row_number().over(Window.orderBy(*cols))


# ---------------------------------------------------------------------------
# 1. Витрина продаж по продуктам
# ---------------------------------------------------------------------------

def product_sales(star: dict[str, DataFrame]) -> Report:
    p = star["dim_product"]
    sales = agg_sales(sales_facts(star), "product_key")
    by_category = Window.partitionBy("category")

    df = (p.join(sales, "product_key", "left")
          .na.fill({"orders_count": 0, "total_quantity": 0, "total_revenue": 0.0})
          .select(
              "product_key", "product_name", "category", "pet_category", "brand",
              money(F.col("price")).alias("price"),
              "orders_count", "total_quantity",
              money("total_revenue").alias("total_revenue"),
              F.col("rating").cast("double").alias("avg_rating"),
              F.col("reviews").cast("long").alias("reviews_count"))
          .withColumn("quantity_rank",
                      rank_by(F.desc("total_quantity"), F.desc("total_revenue"), "product_key"))
          .withColumn("revenue_rank",
                      rank_by(F.desc("total_revenue"), F.desc("total_quantity"), "product_key"))
          .withColumn("category_revenue", money(F.sum("total_revenue").over(by_category)))
          .withColumn("category_quantity", F.sum("total_quantity").over(by_category).cast("long"))
          .withColumn("category_share_pct",
                      money(F.col("total_revenue") * 100 / F.col("category_revenue"))))
    return Report("report_product_sales", df, "product_key",
                  "Продажи по продуктам: топ по количеству, выручка по категориям, рейтинг и отзывы",
                  cassandra_partition=["product_key"],
                  rankings=["total_quantity", "total_revenue"],
                  neo4j_label="ProductSales")


# ---------------------------------------------------------------------------
# 2. Витрина продаж по клиентам
# ---------------------------------------------------------------------------

def customer_sales(star: dict[str, DataFrame]) -> Report:
    c = star["dim_customer"]
    sales = agg_sales(sales_facts(star), "customer_key")
    by_country = Window.partitionBy("country")

    df = (c.join(sales, "customer_key", "left")
          .na.fill({"orders_count": 0, "total_quantity": 0, "total_revenue": 0.0})
          .select(
              "customer_key", "first_name", "last_name", "email", "age", "country",
              "orders_count", "total_quantity",
              money("total_revenue").alias("total_spent"),
              money(F.col("total_revenue") / F.greatest(F.col("orders_count"), F.lit(1)))
              .alias("avg_check"))
          .withColumn("spent_rank", rank_by(F.desc("total_spent"), "customer_key"))
          .withColumn("country_customers", F.count("*").over(by_country))
          .withColumn("country_total_spent", money(F.sum("total_spent").over(by_country))))
    return Report("report_customer_sales", df, "customer_key",
                  "Продажи по клиентам: топ по сумме покупок, распределение по странам, средний чек",
                  cassandra_partition=["customer_key"],
                  rankings=["total_spent", "avg_check"],
                  neo4j_label="CustomerSales")


# ---------------------------------------------------------------------------
# 3. Витрина продаж по времени
# ---------------------------------------------------------------------------

def time_sales(star: dict[str, DataFrame]) -> Report:
    d = star["dim_date"]
    sales = (sales_facts(star).join(d, "date_key")
             .groupBy("year", "quarter", "month", "month_name")
             .agg(F.count("*").alias("orders_count"),
                  F.sum("quantity").cast("long").alias("total_quantity"),
                  F.sum("total_price").alias("revenue")))

    chrono = Window.orderBy("year", "month")
    by_year = Window.partitionBy("year")
    year_to_date = by_year.orderBy("month").rowsBetween(Window.unboundedPreceding, 0)
    by_quarter = Window.partitionBy("year", "quarter")
    same_month = Window.partitionBy("month").orderBy("year")

    df = (sales
          .withColumn("year_month", F.format_string("%04d-%02d", "year", "month"))
          .withColumn("avg_order_value", money(F.col("revenue") / F.col("orders_count")))
          .withColumn("avg_items_per_order", money(F.col("total_quantity") / F.col("orders_count")))
          .withColumn("prev_month_revenue", F.lag("revenue").over(chrono))
          .withColumn("mom_change_pct",
                      money((F.col("revenue") - F.col("prev_month_revenue")) * 100
                            / F.col("prev_month_revenue")))
          .withColumn("prev_year_revenue", F.lag("revenue").over(same_month))
          .withColumn("yoy_change_pct",
                      money((F.col("revenue") - F.col("prev_year_revenue")) * 100
                            / F.col("prev_year_revenue")))
          .withColumn("quarter_revenue", F.sum("revenue").over(by_quarter))
          .withColumn("year_revenue", F.sum("revenue").over(by_year))
          .withColumn("year_orders", F.sum("orders_count").over(by_year))
          .withColumn("year_avg_order_value",
                      money(F.col("year_revenue") / F.col("year_orders")))
          .withColumn("ytd_revenue", F.sum("revenue").over(year_to_date))
          .withColumn("share_of_year_pct", money(F.col("revenue") * 100 / F.col("year_revenue")))
          .withColumn("revenue_rank", rank_by(F.desc("revenue")))
          .select("year_month", "year", "quarter", "month", "month_name",
                  "orders_count", "total_quantity",
                  money("revenue").alias("revenue"), "avg_order_value", "avg_items_per_order",
                  money("prev_month_revenue").alias("prev_month_revenue"), "mom_change_pct",
                  money("prev_year_revenue").alias("prev_year_revenue"), "yoy_change_pct",
                  money("quarter_revenue").alias("quarter_revenue"),
                  money("year_revenue").alias("year_revenue"),
                  F.col("year_orders").cast("long").alias("year_orders"),
                  "year_avg_order_value",
                  money("ytd_revenue").alias("ytd_revenue"),
                  "share_of_year_pct", "revenue_rank"))
    return Report("report_time_sales", df, "year_month",
                  "Продажи по времени: месячные/годовые тренды, сравнение периодов, средний заказ",
                  cassandra_partition=["year"], cassandra_clustering=["month"],
                  rankings=["revenue", "avg_order_value"],
                  neo4j_label="TimeSales")


# ---------------------------------------------------------------------------
# 4. Витрина продаж по магазинам
# ---------------------------------------------------------------------------

def store_sales(star: dict[str, DataFrame]) -> Report:
    s = star["dim_store"]
    sales = agg_sales(sales_facts(star), "store_key")
    by_city = Window.partitionBy("country", "city")
    by_country = Window.partitionBy("country")

    df = (s.join(sales, "store_key", "left")
          .na.fill({"orders_count": 0, "total_quantity": 0, "total_revenue": 0.0})
          .select(
              "store_key", "store_name", "email", "city", "state", "country",
              "orders_count", "total_quantity",
              money("total_revenue").alias("revenue"),
              money(F.col("total_revenue") / F.greatest(F.col("orders_count"), F.lit(1)))
              .alias("avg_check"))
          .withColumn("revenue_rank", rank_by(F.desc("revenue"), "store_key"))
          .withColumn("city_revenue", money(F.sum("revenue").over(by_city)))
          .withColumn("city_orders", F.sum("orders_count").over(by_city).cast("long"))
          .withColumn("country_revenue", money(F.sum("revenue").over(by_country)))
          .withColumn("country_orders", F.sum("orders_count").over(by_country).cast("long"))
          .withColumn("country_stores", F.count("*").over(by_country)))
    return Report("report_store_sales", df, "store_key",
                  "Продажи по магазинам: топ по выручке, распределение по городам и странам, средний чек",
                  cassandra_partition=["store_key"],
                  rankings=["revenue", "avg_check"],
                  neo4j_label="StoreSales")


# ---------------------------------------------------------------------------
# 5. Витрина продаж по поставщикам
# ---------------------------------------------------------------------------

def supplier_sales(star: dict[str, DataFrame]) -> Report:
    sup = star["dim_supplier"]
    facts = sales_facts(star)
    sales = (facts.groupBy("supplier_key").agg(
        F.count("*").alias("orders_count"),
        F.countDistinct("product_key").alias("products_count"),
        F.sum("quantity").cast("long").alias("total_quantity"),
        F.sum("total_price").alias("total_revenue")))
    # средняя цена товаров поставщика — по уникальным товарам, а не по продажам
    prices = (facts.select("supplier_key", "product_key").distinct()
              .join(star["dim_product"].select("product_key", "price"), "product_key")
              .groupBy("supplier_key")
              .agg(F.avg(F.col("price").cast("double")).alias("avg_product_price")))
    by_country = Window.partitionBy("country")

    df = (sup.join(sales, "supplier_key", "left").join(prices, "supplier_key", "left")
          .na.fill({"orders_count": 0, "products_count": 0, "total_quantity": 0,
                    "total_revenue": 0.0})
          .select(
              "supplier_key", "supplier_name", "email", "contact_name", "city", "country",
              F.col("products_count").cast("long").alias("products_count"),
              "orders_count", "total_quantity",
              money("total_revenue").alias("revenue"),
              money("avg_product_price").alias("avg_product_price"))
          .withColumn("revenue_rank", rank_by(F.desc("revenue"), "supplier_key"))
          .withColumn("country_revenue", money(F.sum("revenue").over(by_country)))
          .withColumn("country_orders", F.sum("orders_count").over(by_country).cast("long"))
          .withColumn("country_quantity", F.sum("total_quantity").over(by_country).cast("long"))
          .withColumn("country_suppliers", F.count("*").over(by_country)))
    return Report("report_supplier_sales", df, "supplier_key",
                  "Продажи по поставщикам: топ по выручке, средняя цена товаров, распределение по странам",
                  cassandra_partition=["supplier_key"],
                  rankings=["revenue", "avg_product_price"],
                  neo4j_label="SupplierSales")


# ---------------------------------------------------------------------------
# 6. Витрина качества продукции
# ---------------------------------------------------------------------------

def product_quality(star: dict[str, DataFrame]) -> Report:
    p = star["dim_product"]
    sales = agg_sales(sales_facts(star), "product_key")

    base = (p.join(sales, "product_key", "left")
            .na.fill({"orders_count": 0, "total_quantity": 0, "total_revenue": 0.0})
            .select("product_key", "product_name", "category", "brand",
                    F.col("rating").cast("double").alias("rating"),
                    F.col("reviews").cast("long").alias("reviews_count"),
                    "orders_count", "total_quantity",
                    money("total_revenue").alias("revenue")))

    corr = base.agg(
        F.corr("rating", "total_quantity").alias("corr_rating_quantity"),
        F.corr("rating", "revenue").alias("corr_rating_revenue"),
        F.corr("reviews_count", "total_quantity").alias("corr_reviews_quantity"),
    ).select(*[F.round(c, 4).alias(c) for c in
               ["corr_rating_quantity", "corr_rating_revenue", "corr_reviews_quantity"]])

    by_category = Window.partitionBy("category")
    df = (base.crossJoin(F.broadcast(corr))
          .withColumn("rating_rank_desc",
                      rank_by(F.desc("rating"), F.desc("reviews_count"), "product_key"))
          .withColumn("rating_rank_asc",
                      rank_by(F.asc("rating"), F.desc("reviews_count"), "product_key"))
          .withColumn("reviews_rank",
                      rank_by(F.desc("reviews_count"), F.desc("rating"), "product_key"))
          .withColumn("category_avg_rating", F.round(F.avg("rating").over(by_category), 2))
          .withColumn("category_reviews", F.sum("reviews_count").over(by_category).cast("long")))
    return Report("report_product_quality", df, "product_key",
                  "Качество продукции: лучшие/худшие по рейтингу, корреляция рейтинга и продаж, отзывы",
                  cassandra_partition=["product_key"],
                  rankings=["rating", "reviews_count"],
                  neo4j_label="ProductQuality")


def build_reports(star: dict[str, DataFrame]) -> list[Report]:
    reports = [product_sales(star), customer_sales(star), time_sales(star),
               store_sales(star), supplier_sales(star), product_quality(star)]
    for r in reports:
        r.df = r.df.cache()
    return reports
