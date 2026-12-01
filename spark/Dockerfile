# Образ Spark 3.5 (Scala 2.12, Java 17, Python 3) с предзагруженными коннекторами
# к PostgreSQL, ClickHouse, Cassandra, MongoDB, Neo4j и Python-клиентом Valkey/Redis.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

ENV SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

# Maven-координаты коннекторов (вместе с транзитивными зависимостями)
ARG SPARK_PACKAGES="org.postgresql:postgresql:42.7.4,\
com.clickhouse:clickhouse-jdbc:0.6.5,\
org.apache.httpcomponents.client5:httpclient5:5.3.1,\
com.datastax.spark:spark-cassandra-connector_2.12:3.5.1,\
org.mongodb.spark:mongo-spark-connector_2.12:10.4.0,\
org.neo4j:neo4j-connector-apache-spark_2.12:5.3.1_for_spark_3"

# Python-клиент для Valkey (протокол совместим с Redis)
RUN pip3 install --no-cache-dir redis==5.2.1

# Скачиваем коннекторы один раз при сборке образа (через Ivy самого Spark)
# и складываем в /opt/connectors — джобы не зависят от Maven Central при запуске.
# slf4j-api исключаем: в Spark уже есть более новая версия.
RUN mkdir -p /tmp/warmup /opt/connectors \
 && echo 'print("connectors resolved")' > /tmp/warmup/noop.py \
 && spark-submit --master 'local[1]' --conf spark.jars.ivy=/tmp/ivy \
        --packages "${SPARK_PACKAGES}" /tmp/warmup/noop.py \
 && cp /tmp/ivy/jars/*.jar /opt/connectors/ \
 && rm -f /opt/connectors/org.slf4j_slf4j-api-*.jar \
 && rm -rf /tmp/warmup /tmp/ivy

COPY spark-defaults.conf log4j2.properties /opt/spark/conf/

USER spark
WORKDIR /opt/jobs
