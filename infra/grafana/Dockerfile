# Grafana with the ClickHouse data source plugin installed at build time, so containers start
# without downloading anything.
FROM grafana/grafana:13.2.6

ARG CLICKHOUSE_PLUGIN_VERSION=4.23.5
ENV GF_PATHS_PLUGINS=/var/lib/grafana-plugins

USER root
RUN mkdir -p /var/lib/grafana-plugins \
    && grafana cli --pluginsDir /var/lib/grafana-plugins \
        plugins install grafana-clickhouse-datasource "${CLICKHOUSE_PLUGIN_VERSION}" \
    && chown -R 472:0 /var/lib/grafana-plugins
USER 472
