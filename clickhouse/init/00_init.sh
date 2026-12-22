#!/bin/bash
# ClickHouse ilk açılışta bu betiği çalıştırır: şablondaki Kafka adresi ve topic
# adlarını ortam değişkenlerinden (.env) doldurur ve şemayı oluşturur.
set -e
sed -e "s|__KAFKA_BOOTSTRAP__|${KAFKA_BOOTSTRAP:-kafka:9092}|g" \
    -e "s|__TOPIC_RAW__|${TOPIC_RAW:-traffic.raw}|g" \
    -e "s|__TOPIC_METRICS__|${TOPIC_METRICS:-traffic.metrics}|g" \
    -e "s|__TOPIC_TLS_STATE__|${TOPIC_TLS_STATE:-traffic.tls_state}|g" \
    -e "s|__TOPIC_EVENTS__|${TOPIC_EVENTS:-traffic.events}|g" \
    /docker-entrypoint-initdb.d/schema.sql.tpl \
  | clickhouse client --user "${CLICKHOUSE_USER}" --password "${CLICKHOUSE_PASSWORD}" --multiquery
echo "[clickhouse-init] şema oluşturuldu"
