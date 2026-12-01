

from pyspark.sql import types as T

from common import (CH_DRIVER, CH_PASSWORD, CH_URL, CH_USER, get_spark, jdbc_execute,
                    read_star, write_jdbc)
from reports import Report, build_reports

CH_TYPES = {
    T.StringType: "String",
    T.IntegerType: "Int32",
    T.LongType: "Int64",
    T.DoubleType: "Float64",
    T.FloatType: "Float32",
    T.BooleanType: "Bool",
    T.DateType: "Date",
    T.TimestampType: "DateTime",
}


def clickhouse_type(field: T.StructField, is_key: bool) -> str:
    if isinstance(field.dataType, T.DecimalType):
        base = f"Decimal({field.dataType.precision}, {field.dataType.scale})"
    else:
        base = CH_TYPES[type(field.dataType)]
    return base if is_key else f"Nullable({base})"


def create_table_sql(report: Report) -> str:
    cols = ",\n    ".join(
        f"`{f.name}` {clickhouse_type(f, f.name == report.key)}" for f in report.df.schema)
    return (f"CREATE TABLE {report.name} (\n    {cols}\n)\n"
            f"ENGINE = MergeTree\nORDER BY `{report.key}`\n"
            f"COMMENT '{report.description}'")


def main() -> None:
    spark = get_spark("star_to_clickhouse_reports")
    reports = build_reports(read_star(spark))

    for report in reports:
        df = report.df.where(report.df[report.key].isNotNull())
        jdbc_execute(spark, CH_URL, CH_USER, CH_PASSWORD, CH_DRIVER, [
            f"DROP TABLE IF EXISTS {report.name}",
            create_table_sql(report),
        ])
        write_jdbc(df, CH_URL, CH_USER, CH_PASSWORD, CH_DRIVER, report.name,
                   isolationLevel="NONE")
        print(f"ClickHouse  {report.name:<24} rows: {df.count()}")

    spark.stop()


if __name__ == "__main__":
    main()
