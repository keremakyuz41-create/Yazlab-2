FROM grafana/grafana:11.2.0
# ClickHouse eklentisi imaja gömülür: her açılışta internetten indirilmesi gerekmez
RUN for i in 1 2 3 4 5; do \
      grafana cli --pluginsDir /var/lib/grafana/plugins plugins install grafana-clickhouse-datasource 4.4.0 && exit 0; \
      sleep 5; \
    done; exit 1
