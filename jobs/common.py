"""Общие утилиты Spark-джоб: SparkSession, параметры подключений, JDBC-хелперы."""

import os
import re

from pyspark.sql import DataFrame, SparkSession


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


# --- PostgreSQL (источник mock_data и модель "звезда") -----------------------
PG_URL = env("PG_URL", "jdbc:postgresql://postgres:5432/petshop")
PG_USER = env("PG_USER", "postgres")
PG_PASSWORD = env("PG_PASSWORD", "postgres")
PG_DRIVER = "org.postgresql.Driver"

# --- ClickHouse ---------------------------------------------------------------
CH_URL = env("CH_URL", "jdbc:clickhouse://clickhouse:8123/reports")
CH_USER = env("CH_USER", "spark")
CH_PASSWORD = env("CH_PASSWORD", "spark")
CH_DRIVER = "com.clickhouse.jdbc.ClickHouseDriver"

# --- Cassandra ----------------------------------------------------------------
CASSANDRA_HOST = env("CASSANDRA_HOST", "cassandra")
CASSANDRA_KEYSPACE = env("CASSANDRA_KEYSPACE", "reports")

# --- MongoDB ------------------------------------------------------------------
MONGO_URI = env("MONGO_URI", "mongodb://root:example@mongodb:27017/?authSource=admin")
MONGO_DB = env("MONGO_DB", "reports")

# --- Neo4j --------------------------------------------------------------------
NEO4J_URL = env("NEO4J_URL", "bolt://neo4j:7687")
NEO4J_USER = env("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = env("NEO4J_PASSWORD", "password123")

# --- Valkey -------------------------------------------------------------------
VALKEY_HOST = env("VALKEY_HOST", "valkey")
VALKEY_PORT = int(env("VALKEY_PORT", "6379"))

STAR_TABLES = [
    "dim_date", "dim_customer", "dim_seller", "dim_store",
    "dim_supplier", "dim_product", "fact_sales",
]


def get_spark(app_name: str, conf: dict | None = None) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    for key, value in (conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# --- JDBC ---------------------------------------------------------------------

def read_jdbc(spark: SparkSession, url: str, user: str, password: str, driver: str,
              table: str, **options) -> DataFrame:
    reader = (spark.read.format("jdbc")
              .option("url", url).option("user", user).option("password", password)
              .option("driver", driver).option("dbtable", table))
    for key, value in options.items():
        reader = reader.option(key, value)
    return reader.load()


def write_jdbc(df: DataFrame, url: str, user: str, password: str, driver: str,
               table: str, **options) -> None:
    """Дозапись в заранее созданную таблицу (DDL создаём сами, а не Spark)."""
    writer = (df.write.format("jdbc").mode("append")
              .option("url", url).option("user", user).option("password", password)
              .option("driver", driver).option("dbtable", table)
              .option("batchsize", "5000"))
    for key, value in options.items():
        writer = writer.option(key, value)
    writer.save()


def jdbc_execute(spark: SparkSession, url: str, user: str, password: str,
                 driver: str, statements: list[str]) -> None:
    """Выполняет DDL/DML на стороне драйвера через JDBC (py4j).

    Драйвер создаётся напрямую: java.sql.DriverManager не видит классы,
    загруженные через spark.jars.packages.
    """
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", user)
    props.setProperty("password", password)
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver_obj = jvm.java.lang.Class.forName(driver, True, loader).newInstance()
    conn = driver_obj.connect(url, props)
    try:
        stmt = conn.createStatement()
        for sql in statements:
            stmt.execute(sql)
        stmt.close()
    finally:
        conn.close()


def split_sql(script: str) -> list[str]:
    """Разбивает SQL-скрипт на операторы (без процедур/функций), убирая комментарии."""
    script = re.sub(r"--[^\n]*", "", script)
    return [s.strip() for s in script.split(";") if s.strip()]


def read_pg(spark: SparkSession, table: str, **options) -> DataFrame:
    return read_jdbc(spark, PG_URL, PG_USER, PG_PASSWORD, PG_DRIVER, table, **options)


def read_star(spark: SparkSession) -> dict[str, DataFrame]:
    """Читает все таблицы модели "звезда" из PostgreSQL (кэшируем — небольшие)."""
    return {name: read_pg(spark, name).cache() for name in STAR_TABLES}
