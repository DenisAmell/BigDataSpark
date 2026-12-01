
from pyspark.sql import functions as F

from common import MONGO_DB, MONGO_URI, get_spark, read_star
from reports import build_reports


def main() -> None:
    spark = get_spark("star_to_mongodb_reports", {
        "spark.mongodb.write.connection.uri": MONGO_URI,
    })
    reports = build_reports(read_star(spark))

    for report in reports:
        df = report.df.withColumn("_id", F.col(report.key))
        (df.write.format("mongodb").mode("overwrite")
         .option("database", MONGO_DB)
         .option("collection", report.name)
         .save())
        print(f"MongoDB     {report.name:<24} docs: {df.count()}")

    spark.stop()


if __name__ == "__main__":
    main()
