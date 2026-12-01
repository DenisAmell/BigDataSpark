"""Звезда (PostgreSQL) -> 6 витрин в Neo4j.

Каждая строка витрины — узел с меткой :Report и меткой витрины
(:ProductSales, :CustomerSales, :TimeSales, :StoreSales, :SupplierSales,
:ProductQuality). Для узлов создаются ограничения уникальности по ключу.
Дополнительно строятся связи, которые удобно исследовать графом:
  (:CustomerSales)-[:LIVES_IN]->(:Country)
  (:StoreSales)-[:LOCATED_IN]->(:Country)
  (:SupplierSales)-[:LOCATED_IN]->(:Country)
  (:ProductSales)-[:SAME_PRODUCT]->(:ProductQuality)
"""

from pyspark.sql import DataFrame

from common import NEO4J_PASSWORD, NEO4J_URL, NEO4J_USER, get_spark, read_star
from reports import build_reports

LABELS = ["ProductSales", "CustomerSales", "TimeSales", "StoreSales",
          "SupplierSales", "ProductQuality", "Country"]


def neo4j_writer(df: DataFrame):
    return (df.write.format("org.neo4j.spark.DataSource")
            .option("url", NEO4J_URL)
            .option("authentication.type", "basic")
            .option("authentication.basic.username", NEO4J_USER)
            .option("authentication.basic.password", NEO4J_PASSWORD))


def run_cypher(spark, statements: list[str]) -> None:
    """Выполняет служебный Cypher на драйвере через Neo4j Java Driver (идёт с коннектором)."""
    jvm = spark.sparkContext._jvm
    driver = jvm.org.neo4j.driver.GraphDatabase.driver(
        NEO4J_URL, jvm.org.neo4j.driver.AuthTokens.basic(NEO4J_USER, NEO4J_PASSWORD))
    try:
        session = driver.session()
        for statement in statements:
            session.run(statement).consume()
        session.close()
    finally:
        driver.close()


def main() -> None:
    spark = get_spark("star_to_neo4j_reports")
    reports = build_reports(read_star(spark))

    # очистка предыдущего запуска и ограничения уникальности
    cleanup = [f"MATCH (n:{label}) DETACH DELETE n" for label in LABELS]
    constraints = [
        f"CREATE CONSTRAINT {r.neo4j_label.lower()}_key IF NOT EXISTS "
        f"FOR (n:{r.neo4j_label}) REQUIRE n.{r.key} IS UNIQUE" for r in reports
    ] + ["CREATE CONSTRAINT country_name IF NOT EXISTS FOR (n:Country) REQUIRE n.name IS UNIQUE"]
    run_cypher(spark, cleanup + constraints)

    for report in reports:
        df = report.df.where(report.df[report.key].isNotNull())
        (neo4j_writer(df).mode("Overwrite")
         .option("labels", f":Report:{report.neo4j_label}")
         .option("node.keys", report.key)
         .save())
        print(f"Neo4j       {report.name:<24} nodes: {df.count()}")

    # связи узлов витрин со странами и между витринами продуктов
    run_cypher(spark, [
        "MATCH (c:CustomerSales) WHERE c.country IS NOT NULL "
        "MERGE (k:Country {name: c.country}) MERGE (c)-[:LIVES_IN]->(k)",
        "MATCH (s:StoreSales) WHERE s.country IS NOT NULL "
        "MERGE (k:Country {name: s.country}) MERGE (s)-[:LOCATED_IN]->(k)",
        "MATCH (s:SupplierSales) WHERE s.country IS NOT NULL "
        "MERGE (k:Country {name: s.country}) MERGE (s)-[:LOCATED_IN]->(k)",
        "MATCH (p:ProductSales), (q:ProductQuality) WHERE p.product_key = q.product_key "
        "MERGE (p)-[:SAME_PRODUCT]->(q)",
    ])
    print("Neo4j       relationships created")

    spark.stop()


if __name__ == "__main__":
    main()
