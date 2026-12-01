
from pyspark.sql import functions as F

from common import CASSANDRA_HOST, CASSANDRA_KEYSPACE, get_spark, read_star
from reports import build_reports

CATALOG = "cass"


def main() -> None:
    spark = get_spark("star_to_cassandra_reports", {
        "spark.cassandra.connection.host": CASSANDRA_HOST,
        # null не пишем, чтобы не плодить tombstone-ячейки
        "spark.cassandra.output.ignoreNulls": "true",
        "spark.sql.extensions": "com.datastax.spark.connector.CassandraSparkExtensions",
        f"spark.sql.catalog.{CATALOG}": "com.datastax.spark.connector.datasource.CassandraCatalog",
    })
    reports = build_reports(read_star(spark))

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG}.{CASSANDRA_KEYSPACE} "
              "WITH DBPROPERTIES (class='SimpleStrategy', replication_factor='1')")

    for report in reports:
        table = f"{CATALOG}.{CASSANDRA_KEYSPACE}.{report.name}"
        key_cols = report.cassandra_partition + report.cassandra_clustering
        df = report.df.dropna(subset=key_cols)

        spark.sql(f"DROP TABLE IF EXISTS {table}")
        writer = (df.writeTo(table)
                  .partitionedBy(*[F.col(c) for c in report.cassandra_partition]))
        if report.cassandra_clustering:
            writer = writer.tableProperty(
                "clustering_key", ",".join(f"{c}.asc" for c in report.cassandra_clustering))
        writer.create()
        print(f"Cassandra   {report.name:<24} rows: {df.count()}")

    spark.stop()


if __name__ == "__main__":
    main()
