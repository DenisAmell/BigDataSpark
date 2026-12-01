import os

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import (PG_DRIVER, PG_PASSWORD, PG_URL, PG_USER, get_spark, jdbc_execute,
                    read_pg, split_sql, write_jdbc)

DDL_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql", "star_ddl.sql")

PRODUCT_ATTRS = {
    "product_name": "product_name",
    "category": "product_category",
    "pet_category": "pet_category",
    "brand": "product_brand",
    "color": "product_color",
    "size": "product_size",
    "material": "product_material",
    "price": "product_price",
    "stock_quantity": "product_quantity",
    "weight": "product_weight",
    "rating": "product_rating",
    "reviews": "product_reviews",
    "release_date": "product_release_date",
    "expiry_date": "product_expiry_date",
    "description": "product_description",
}


def dimension(src: DataFrame, natural_key: str, key_name: str, columns: dict) -> DataFrame:
    """Измерение: одна строка на естественный ключ (первая по mock_row_id) + суррогатный ключ."""
    first_row = Window.partitionBy(natural_key).orderBy("mock_row_id")
    dim = (src.select("mock_row_id", natural_key,
                      *[F.col(source).alias(target) for target, source in columns.items()
                        if source != natural_key])
           .where(F.col(natural_key).isNotNull())
           .withColumn("_rn", F.row_number().over(first_row))
           .where("_rn = 1")
           .drop("_rn", "mock_row_id"))
    dim = dim.withColumn(key_name, F.row_number().over(Window.orderBy(natural_key)))
    return dim


def main() -> None:
    spark = get_spark("etl_mock_data_to_star")

    # --- Extract ---------------------------------------------------------------
    src = read_pg(spark, "mock_data",
                  partitionColumn="mock_row_id", lowerBound="1", upperBound="10000",
                  numPartitions="4")
    src = (src
           .withColumn("product_hash", F.sha2(F.concat_ws(
               "|", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>"))
                      for c in PRODUCT_ATTRS.values()]), 256))
           .cache())
    print(f"mock_data rows: {src.count()}")

    # --- Transform: измерения ----------------------------------------------------
    dim_customer = dimension(src, "customer_email", "customer_key", {
        "first_name": "customer_first_name", "last_name": "customer_last_name",
        "age": "customer_age", "country": "customer_country",
        "postal_code": "customer_postal_code", "pet_type": "customer_pet_type",
        "pet_name": "customer_pet_name", "pet_breed": "customer_pet_breed",
    }).withColumnRenamed("customer_email", "email")

    dim_seller = dimension(src, "seller_email", "seller_key", {
        "first_name": "seller_first_name", "last_name": "seller_last_name",
        "country": "seller_country", "postal_code": "seller_postal_code",
    }).withColumnRenamed("seller_email", "email")

    dim_store = dimension(src, "store_email", "store_key", {
        "store_name": "store_name", "location": "store_location", "city": "store_city",
        "state": "store_state", "country": "store_country", "phone": "store_phone",
    }).withColumnRenamed("store_email", "email")

    dim_supplier = dimension(src, "supplier_email", "supplier_key", {
        "supplier_name": "supplier_name", "contact_name": "supplier_contact",
        "phone": "supplier_phone", "address": "supplier_address",
        "city": "supplier_city", "country": "supplier_country",
    }).withColumnRenamed("supplier_email", "email")

    dim_product = dimension(src, "product_hash", "product_key", PRODUCT_ATTRS)

    dim_date = (src.select(F.col("sale_date").alias("full_date"))
                .where(F.col("full_date").isNotNull()).distinct()
                .select(
                    F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
                    "full_date",
                    F.dayofmonth("full_date").alias("day"),
                    F.month("full_date").alias("month"),
                    F.date_format("full_date", "MMMM").alias("month_name"),
                    F.quarter("full_date").alias("quarter"),
                    F.year("full_date").alias("year"),
                    # Spark: 1 = воскресенье ... 7 = суббота -> ISO: 1 = понедельник
                    (((F.dayofweek("full_date") + 5) % 7) + 1).alias("day_of_week"),
                    F.dayofweek("full_date").isin(1, 7).alias("is_weekend")))

    # --- Transform: факты --------------------------------------------------------
    fact_sales = (src.alias("m")
                  .join(dim_customer.select("customer_key", F.col("email").alias("customer_email")),
                        "customer_email")
                  .join(dim_seller.select("seller_key", F.col("email").alias("seller_email")),
                        "seller_email")
                  .join(dim_store.select("store_key", F.col("email").alias("store_email")),
                        "store_email")
                  .join(dim_supplier.select("supplier_key", F.col("email").alias("supplier_email")),
                        "supplier_email")
                  .join(dim_product.select("product_key", "product_hash"), "product_hash")
                  .select(
                      F.col("mock_row_id").alias("sale_key"),
                      F.date_format("sale_date", "yyyyMMdd").cast("int").alias("date_key"),
                      "customer_key", "seller_key", "product_key", "store_key", "supplier_key",
                      F.col("sale_quantity").alias("quantity"),
                      F.col("product_price").alias("unit_price"),
                      F.col("sale_total_price").alias("total_price"),
                      "source_file",
                      F.col("id").alias("source_id")))

    tables = [
        ("dim_date", dim_date),
        ("dim_customer", dim_customer),
        ("dim_seller", dim_seller),
        ("dim_store", dim_store),
        ("dim_supplier", dim_supplier),
        ("dim_product", dim_product),
        ("fact_sales", fact_sales),
    ]

    # --- Load ------------------------------------------------------------------
    with open(DDL_PATH, encoding="utf-8") as fh:
        jdbc_execute(spark, PG_URL, PG_USER, PG_PASSWORD, PG_DRIVER, split_sql(fh.read()))

    for name, df in tables:
        df = df.cache()
        write_jdbc(df, PG_URL, PG_USER, PG_PASSWORD, PG_DRIVER, name)
        print(f"{name:<14} rows written: {df.count()}")

    jdbc_execute(spark, PG_URL, PG_USER, PG_PASSWORD, PG_DRIVER, ["ANALYZE"])
    spark.stop()


if __name__ == "__main__":
    main()
