#!/usr/bin/env bash
# Последовательный запуск всех Spark-джоб внутри контейнера spark-master:
#   docker compose exec spark-master bash /opt/jobs/run_all.sh
# Можно передать подмножество: bash /opt/jobs/run_all.sh etl_to_star reports_to_clickhouse
set -euo pipefail

JOBS=("$@")
if [ ${#JOBS[@]} -eq 0 ]; then
  JOBS=(etl_to_star reports_to_clickhouse reports_to_cassandra reports_to_mongodb
        reports_to_neo4j reports_to_valkey)
fi

for job in "${JOBS[@]}"; do
  echo "================ ${job} ================"
  spark-submit /opt/jobs/"${job}".py
done
