
import redis

from common import VALKEY_HOST, VALKEY_PORT, get_spark, read_star
from reports import build_reports


def write_partition(rows, name: str, key: str, ranks: list[str], metrics: list[str],
                    host: str, port: int):
    client = redis.Redis(host=host, port=port)
    pipe = client.pipeline(transaction=False)
    for i, row in enumerate(rows, start=1):
        data = row.asDict()
        row_id = str(data[key])
        pipe.hset(f"{name}:{row_id}",
                  mapping={k: str(v) for k, v in data.items() if v is not None})
        for col in ranks:
            if data.get(col) is not None:
                pipe.zadd(f"{name}:top:{col}", {row_id: float(data[col])})
        for col in metrics:
            if data.get(col) is not None:
                pipe.zadd(f"{name}:by:{col}", {row_id: float(data[col])})
        if i % 1000 == 0:
            pipe.execute()
    pipe.execute()
    client.close()


def main() -> None:
    spark = get_spark("star_to_valkey_reports")
    reports = build_reports(read_star(spark))
    client = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT)

    for report in reports:
        # очистка предыдущего запуска
        keys = list(client.scan_iter(match=f"{report.name}:*", count=5000))
        for i in range(0, len(keys), 5000):
            client.delete(*keys[i:i + 5000])

        name, key, metrics = report.name, report.key, report.rankings
        ranks = [c for c in report.df.columns if "_rank" in c]
        host, port = VALKEY_HOST, VALKEY_PORT
        df = report.df.where(report.df[key].isNotNull())
        df.foreachPartition(
            lambda rows: write_partition(rows, name, key, ranks, metrics, host, port))

        client.hset(f"{name}:meta", mapping={
            "description": report.description,
            "key": key,
            "rows": df.count(),
            "columns": ",".join(df.columns),
            "top_zsets": ",".join(f"{name}:top:{c}" for c in ranks),
            "metric_zsets": ",".join(f"{name}:by:{c}" for c in metrics),
        })
        print(f"Valkey      {name:<24} hashes: {df.count()}")

    client.close()
    spark.stop()


if __name__ == "__main__":
    main()
