
set -e
cli() { echo "> $*"; valkey-cli "$@"; echo; }

# Печатает топ-N строк витрины по рейтингу: ZRANGE <name>:top:<rank> + HMGET полей
top() {
  name=$1; rank=$2; n=$3; shift 3
  echo "> TOP-$n $name by $rank: $*"
  for id in $(valkey-cli ZRANGE "$name:top:$rank" 0 $((n - 1))); do
    echo "  $id | $(valkey-cli HMGET "$name:$id" "$@" | tr '\n' '|')"
  done
  echo
}

for r in report_product_sales report_customer_sales report_time_sales \
         report_store_sales report_supplier_sales report_product_quality; do
  cli HGETALL "$r:meta"
done

# 1. Продукты: топ-10 по количеству, карточка лидера
top report_product_sales quantity_rank 10 product_name category total_quantity total_revenue
cli HGETALL "report_product_sales:$(valkey-cli ZRANGE report_product_sales:top:quantity_rank 0 0)"

# 2. Клиенты: топ-10 по сумме покупок
top report_customer_sales spent_rank 10 first_name last_name country total_spent avg_check

# 3. Время: месяцы по убыванию выручки и карточка месяца
cli ZREVRANGE report_time_sales:by:revenue 0 -1 WITHSCORES
cli HMGET report_time_sales:2021-10 revenue orders_count avg_order_value mom_change_pct ytd_revenue

# 4. Магазины: топ-5 по выручке
top report_store_sales revenue_rank 5 store_name city country revenue avg_check

# 5. Поставщики: топ-5 по выручке
top report_supplier_sales revenue_rank 5 supplier_name country revenue avg_product_price

# 6. Качество: лучшие/худшие по рейтингу, самые обсуждаемые, корреляция
top report_product_quality rating_rank_desc 5 product_name rating reviews_count total_quantity
top report_product_quality rating_rank_asc 5 product_name rating reviews_count total_quantity
top report_product_quality reviews_rank 5 product_name reviews_count rating
cli HMGET report_product_quality:1 corr_rating_quantity corr_rating_revenue corr_reviews_quantity
cli ZCOUNT report_product_quality:by:rating 4.5 +inf
