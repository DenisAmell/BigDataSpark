# BigDataSpark

Анализ больших данных - лабораторная работа №2 - ETL реализованный с помощью Spark

## Задание

Одним из самых популярных фреймворков для работы с Big Data является Apache Spark. Apache Spark - мощный фреймворк, который предлагает широкий набор функциональности для простого написания ETL-пайплайнов.

Что необходимо сделать? 

Необходимо реализовать ETL-пайплайн с помощью Spark, который трансформирует данные из источника (файлы mock_data.csv с номерами) в модель данных звезда в PostgreSQL, а затем на основе модели данных звезда создать ряд отчетов по данным в одной из NoSQL базах данных обязательно и в нескольких других опционально (будет бонусом). Каждый отчет представляет собой отдельную таблицу в NoSQL БД.

Какие отчеты надо создать?
1. Витрина продаж по продуктам
Цель: Анализ выручки, количества продаж и популярности продуктов.
 - Топ-10 самых продаваемых продуктов.
 - Общая выручка по категориям продуктов.
 - Средний рейтинг и количество отзывов для каждого продукта.
2. Витрина продаж по клиентам
Цель: Анализ покупательского поведения и сегментация клиентов.
 - Топ-10 клиентов с наибольшей общей суммой покупок.
 - Распределение клиентов по странам.
 - Средний чек для каждого клиента.
3. Витрина продаж по времени
Цель: Анализ сезонности и трендов продаж.
 - Месячные и годовые тренды продаж.
 - Сравнение выручки за разные периоды.
 - Средний размер заказа по месяцам.
4. Витрина продаж по магазинам
Цель: Анализ эффективности магазинов.
 - Топ-5 магазинов с наибольшей выручкой.
 - Распределение продаж по городам и странам.
 - Средний чек для каждого магазина.
5. Витрина продаж по поставщикам
Цель: Анализ эффективности поставщиков.
 - Топ-5 поставщиков с наибольшей выручкой.
 - Средняя цена товаров от каждого поставщика.
 - Распределение продаж по странам поставщиков.
6. Витрина качества продукции
Цель: Анализ отзывов и рейтингов товаров.
 - Продукты с наивысшим и наименьшим рейтингом.
 - Корреляция между рейтингом и объемом продаж.
 - Продукты с наибольшим количеством отзывов.

В каких NoSQL БД должны быть эти отчеты:
1. **Clickhouse** **(обязательно)**
2. Cassandra (опционально, если будет реализация, то это бонус)
3. Neo4J (опционально, если будет реализация, то это бонус)
4. MongoDB (опционально, если будет реализация, то это бонус)
5. Valkey (опционально, если будет реализация, то это бонус)

![Лабораторная работа №2](https://github.com/user-attachments/assets/2b854382-4c36-4542-a7fb-04fe82a6f6fa)


Алгоритм:

1. Клонируете к себе этот репозиторий.
2. Устанавливаете себе инструмент для работы с запросами SQL (рекомендую DBeaver).
3. Устанавливаете базу данных PostgreSQL (рекомендую установку через docker).
4. Устанавливаете Apache Spark (рекомендую установку через Docker. Для удобства написания кода на Python можно запустить вместе со JupyterNotebook. Для Java - подключить volume и собрать образ Docker, который будет запускать команду spark-submit с java jar-файлом при старте контейнера, сам jar файл собирается отдельно и кладется в подключенный volume)
5. Скачиваете файлы с исходными данными mock_data( * ).csv, где ( * ) номера файлов. Всего 10 файлов, каждый по 1000 строк.
6. Импортируете данные в БД PostgreSQL (например, через механизм импорта csv в DBeaver). Всего в таблице mock_data должно находиться 10000 строк из 10 файлов.
7. Анализируете исходные данные с помощью запросов.
8. Выявляете сущности фактов и измерений.
9. Реализуете приложение на Spark, которое по аналогии с первой лабораторной работой перекладывает исходные данные из PostgreSQL в модель снежинку/звезда в PostgreSQL. (Убедитесь в коннективности Spark и PostgreSQL, настройте сеть между Spark и PostgreSQL, если используете Docker).
10. Устанавливаете ClickHouse (рекомендую установку через Docker. Убедитесь в коннективности Spark и Clickhouse, настройте сеть между Spark и ClickHouse). **(обязательно)**
11. Реализуете приложение на Spark, которое создаёт все 6 перечисленных выше отчетов в виде 6 отдельных таблиц в ClickHouse. **(обязательно)**
12. Устанавливаете Cassandra (рекомендую установку через Docker. Убедитесь в коннективности Spark и Cassandra, настройте сеть между Spark и Cassandra). (опционально)
13. Реализуете приложение на Spark, которое создаёт все 6 перечисленных выше отчетов в виде 6 отдельных таблиц в Cassandra. (опционально)
14. Устанавливаете Neo4j (рекомендую установку через Docker. Убедитесь в коннективности Spark и Neo4j, настройте сеть между Spark и Neo4j). (опционально)
15. Реализуете приложение на Spark, которое создаёт все 6 перечисленных выше отчетов в виде отдельных сущностей в Neo4j. (опционально)
16. Устанавливаете MongoDB (рекомендую установку через Docker. Убедитесь в коннективности Spark и MongoDB, настройте сеть между Spark и MongoDB). (опционально)
17. Реализуете приложение на Spark, которое создаёт все 6 перечисленных выше отчетов в виде 6 отдельных коллекций в MongoDB. (опционально)
18. Устанавливаете Valkey (рекомендую установку через Docker. Убедитесь в коннективности Spark и Valkey, настройте сеть между Spark и Valkey). (опционально)
19. Реализуете приложение на Spark, которое создаёт все 6 перечисленных выше отчетов в виде отдельных записей в Valkey. (опционально)
20. Проверяете отчеты в каждой базе данных средствами языка самой БД (ClickHouse - SQL (DBeaver), Cassandra - CQL (DBeaver), Neo4J - Cipher (DBeaver), MongoDB - MQL (Compass), Valkey - redis-cli).
21. Отправляете работу на проверку лаборантам.

Что должно быть результатом работы?

1. Репозиторий, в котором есть исходные данные mock_data().csv, где () номера файлов. Всего 10 файлов, каждый по 1000 строк.
2. Файл docker-compose.yml с установкой PostgreSQL, Spark, ClickHouse **(обязательно)**, Cassandra (опционально), Neo4j (опционально), MongoDB (опционально), Valkey (опционально) и заполненными данными в PostgreSQL из файлов mock_data(*).csv.
3. Инструкция, как запускать Spark-джобы для проверки лабораторной работы.
4. Код Apache Spark трансформации данных из исходной модели в снежинку/звезду в PostgreSQL.
5. Код Apache Spark трансформации данных из снежинки/звезды в отчеты в ClickHouse.
6. Код Apache Spark трансформации данных из снежинки/звезды в отчеты в Cassandra.
7. Код Apache Spark трансформации данных из снежинки/звезды в отчеты в Neo4j.
8. Код Apache Spark трансформации данных из снежинки/звезды в отчеты в MongoDB.
9. Код Apache Spark трансформации данных из снежинки/звезды в отчеты в Valkey.


## Решение

ETL-пайплайн на PySpark (Spark 3.5.3, standalone-кластер master + worker):

```
CSV (10 × 1000 строк) ──init──▶ PostgreSQL.mock_data
                                   │  etl_to_star.py
                                   ▼
                          PostgreSQL: звезда (fact_sales + 6 измерений)
                                   │  reports.py — 6 витрин
        ┌───────────────┬──────────┼──────────────┬──────────────┐
        ▼               ▼          ▼              ▼              ▼
   ClickHouse       Cassandra   MongoDB         Neo4j          Valkey
  (обязательно)     (бонус)     (бонус)         (бонус)        (бонус)
```

Реализованы все хранилища: ClickHouse (обязательно), а также Cassandra, MongoDB,
Neo4j и Valkey.

### Структура репозитория

| Путь | Назначение |
|---|---|
| `исходные данные/MOCK_DATA*.csv` | 10 исходных файлов по 1000 строк |
| `docker-compose.yml` | PostgreSQL, Spark master/worker, ClickHouse, Cassandra, MongoDB, Neo4j, Valkey |
| `postgres/init/01_mock_data.sql` | создание `mock_data` и загрузка в неё всех 10 CSV при первом старте PostgreSQL |
| `spark/Dockerfile`, `spark/spark-defaults.conf` | образ Spark; коннекторы скачиваются при сборке образа |
| `jobs/etl_to_star.py` | **Spark**: `mock_data` → звезда в PostgreSQL |
| `jobs/sql/star_ddl.sql` | DDL звезды (PK/FK, индексы), выполняется джобой через JDBC |
| `jobs/reports.py` | **Spark**: построение 6 витрин из звезды (общий код для всех NoSQL) |
| `jobs/reports_to_clickhouse.py` | витрины → ClickHouse (JDBC, MergeTree) |
| `jobs/reports_to_cassandra.py` | витрины → Cassandra (spark-cassandra-connector, Cassandra Catalog) |
| `jobs/reports_to_mongodb.py` | витрины → MongoDB (mongo-spark-connector) |
| `jobs/reports_to_neo4j.py` | витрины → Neo4j (neo4j-connector-apache-spark) |
| `jobs/reports_to_valkey.py` | витрины → Valkey (`foreachPartition` + redis-py) |
| `jobs/run_all.sh` | последовательный запуск всех джоб |
| `checks/` | проверочные запросы на языке каждой БД (SQL, CQL, MQL, Cypher, valkey-cli) |

### Модель «звезда» в PostgreSQL

```
                     dim_date
                        │
  dim_customer ─── fact_sales ─── dim_product
                   ╱    │    ╲
         dim_seller     │     dim_supplier
                    dim_store
```

* `fact_sales` — одна строка на продажу: `quantity`, `unit_price`, `total_price`,
  ключи 6 измерений; `sale_key` = `mock_data.mock_row_id`, плюс `source_file`/`source_id`
  для прослеживаемости до исходной строки.
* Измерения: `dim_customer`, `dim_seller`, `dim_store`, `dim_supplier`, `dim_product`, `dim_date`.

Что показал анализ исходных данных и как это учтено:

* `id`, `sale_customer_id`, `sale_seller_id`, `sale_product_id` повторяются в каждом
  файле (1..1000) и при одном id указывают на разных людей и товары, поэтому ключами
  они не служат;
* покупатели, продавцы, магазины и поставщики однозначно определяются по email
  (во всех случаях 10 000 уникальных значений);
* у товара идентификатора нет, поэтому его естественный ключ — SHA-256 от полного
  набора атрибутов (`product_hash`);
* суррогатные ключи — `row_number()` по естественному ключу, поэтому они одинаковы
  от запуска к запуску; джоба пересоздаёт таблицы и её можно запускать повторно.

Сумма `total_price` и `quantity` в `fact_sales` совпадает с `mock_data`
(2 529 852.12 и 54 623), это проверяется в `checks/postgres.sql`.

### Витрины (по одной таблице, коллекции или метке на витрину)

Каждая витрина — одна денормализованная таблица. Топы читаются по колонкам `*_rank`
(`row_number`, ничьи разрешаются по вторичной метрике и ключу). Распределения берутся
из агрегатов по группе (`category_*`, `country_*`, `city_*`), тренды — из колонок
сравнения периодов.

| Витрина | Ключ | Что внутри |
|---|---|---|
| `report_product_sales` | `product_key` | количество, выручка, число продаж; `quantity_rank` / `revenue_rank` (топ-10); `category_revenue`, `category_quantity`, `category_share_pct` (выручка по категориям); `avg_rating`, `reviews_count` |
| `report_customer_sales` | `customer_key` | `total_spent`, `orders_count`, `avg_check` (средний чек); `spent_rank` (топ-10); `country_customers`, `country_total_spent` (распределение по странам) |
| `report_time_sales` | `year_month` | помесячно: заказы, выручка, `avg_order_value`; `prev_month_revenue`, `mom_change_pct`, `prev_year_revenue`, `yoy_change_pct`; `quarter_revenue`, `year_revenue`, `ytd_revenue`, `share_of_year_pct`, `year_avg_order_value` |
| `report_store_sales` | `store_key` | выручка, `avg_check`; `revenue_rank` (топ-5); `city_revenue`/`city_orders`, `country_revenue`/`country_orders`/`country_stores` |
| `report_supplier_sales` | `supplier_key` | выручка, `avg_product_price` (по уникальным товарам), `products_count`; `revenue_rank` (топ-5); `country_revenue`/`country_quantity`/`country_suppliers` |
| `report_product_quality` | `product_key` | `rating`, `reviews_count`, продажи; `rating_rank_desc` / `rating_rank_asc` (лучшие и худшие), `reviews_rank`; корреляции `corr_rating_quantity`, `corr_rating_revenue`, `corr_reviews_quantity`; `category_avg_rating` |

Как витрины хранятся в каждой БД:

* **ClickHouse** — база `reports`, 6 таблиц `MergeTree ORDER BY <ключ>`. DDL строится по схеме DataFrame.
* **Cassandra** — keyspace `reports`, 6 таблиц. `PRIMARY KEY (<ключ>)`; у витрины по времени `PRIMARY KEY ((year), month)`, то есть месяцы года хранятся в одной партиции по порядку.
* **MongoDB** — база `reports`, 6 коллекций, `_id` = ключ витрины.
* **Neo4j** — узлы `:Report:<Витрина>` (`ProductSales`, `CustomerSales`, `TimeSales`, `StoreSales`, `SupplierSales`, `ProductQuality`) с ограничениями уникальности по ключу. Дополнительно есть связи `(:CustomerSales)-[:LIVES_IN]->(:Country)`, `(:StoreSales|SupplierSales)-[:LOCATED_IN]->(:Country)` и `(:ProductSales)-[:SAME_PRODUCT]->(:ProductQuality)`.
* **Valkey** — `HASH report_x:<ключ>` хранит строку витрины. `ZSET report_x:top:<*_rank>` хранит место в рейтинге (`ZRANGE … 0 9` даёт топ-10). `ZSET report_x:by:<метрика>` хранит значение метрики. `HASH report_x:meta` описывает витрину.

> Особенность данных: каждая из 10 000 строк описывает уникальных покупателя, магазин,
> поставщика и товар, поэтому на каждый из них приходится ровно одна продажа.
> Топы клиентов, магазинов и поставщиков фактически ранжируют отдельные продажи.
> Содержательные срезы здесь — категории, страны и месяцы.
> Данные покрывают только 2021 год, поэтому `prev_year_revenue` и `yoy_change_pct` пустые (null).

## Как запустить и проверить

Нужен Docker Desktop (около 6 ГБ RAM на все контейнеры). Свободными должны быть порты
5432, 8080, 8081, 4040, 8123, 9000, 9042, 27017, 7474, 7687, 6379.

**1. Поднять окружение.** Образ Spark собирается вместе с коннекторами. PostgreSQL при
первом старте загружает 10 CSV в `mock_data`. `--wait` ждёт, пока все БД станут healthy
(Cassandra стартует 1–2 минуты).

```bash
docker compose up -d --build --wait
```

Если порт 5432 занят другим PostgreSQL, поменяйте внешний порт:
`POSTGRES_PORT=5433 docker compose up -d --build --wait` (в PowerShell:
`$env:POSTGRES_PORT=5433; docker compose up -d --build --wait`).

**2. Запустить Spark-джобы.** Все сразу, около 3 минут:

```bash
docker compose exec spark-master bash /opt/jobs/run_all.sh
```

или по отдельности, в нужном порядке. Сначала звезда, затем любые витрины:

```bash
docker compose exec spark-master spark-submit /opt/jobs/etl_to_star.py
docker compose exec spark-master spark-submit /opt/jobs/reports_to_clickhouse.py
docker compose exec spark-master spark-submit /opt/jobs/reports_to_cassandra.py
docker compose exec spark-master spark-submit /opt/jobs/reports_to_mongodb.py
docker compose exec spark-master spark-submit /opt/jobs/reports_to_neo4j.py
docker compose exec spark-master spark-submit /opt/jobs/reports_to_valkey.py
```

Джобы выполняются на кластере `spark://spark-master:7077` (UI: http://localhost:8080) и
идемпотентны: повторный запуск пересоздаёт таблицы.

> В Git Bash на Windows перед командами с путями `/opt/...` и `/checks/...` задайте
> `export MSYS_NO_PATHCONV=1`, иначе Git Bash подставит к ним свой путь. В PowerShell и cmd это не нужно.

**3. Проверить результат средствами каждой БД.** Папка `checks/` смонтирована в контейнеры:

```bash
docker compose exec postgres   psql -U postgres -d petshop -f /checks/postgres.sql
docker compose exec clickhouse clickhouse-client -u spark --password spark -d reports --queries-file /checks/clickhouse.sql
docker compose exec cassandra  cqlsh -f /checks/cassandra.cql
docker compose exec mongodb    mongosh -u root -p example --quiet /checks/mongodb.js
docker compose exec neo4j      cypher-shell -u neo4j -p password123 -f /checks/neo4j.cypher
docker compose exec valkey     sh /checks/valkey.sh
```

Подключение из DBeaver, Compass, Neo4j Browser и redis-cli:

| БД | Адрес | Логин / пароль | База |
|---|---|---|---|
| PostgreSQL | `localhost:5432` | `postgres` / `postgres` | `petshop` |
| ClickHouse | `localhost:8123` (HTTP/JDBC), `9000` (native) | `spark` / `spark` | `reports` |
| Cassandra | `localhost:9042` | — | keyspace `reports` |
| MongoDB | `mongodb://root:example@localhost:27017/?authSource=admin` | `root` / `example` | `reports` |
| Neo4j | http://localhost:7474, `bolt://localhost:7687` | `neo4j` / `password123` | — |
| Valkey | `localhost:6379` | — | — |

**4. Остановить окружение:** `docker compose down`. Чтобы удалить и данные: `docker compose down -v`.

---

