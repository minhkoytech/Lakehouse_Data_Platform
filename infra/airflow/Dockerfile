ARG AIRFLOW_VERSION=3.3.2
FROM apache/airflow:${AIRFLOW_VERSION}
ARG AIRFLOW_VERSION

COPY requirements.txt /requirements.txt
# Pinning apache-airflow stops pip from upgrading or downgrading Airflow itself.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt

# dbt gets its own virtualenv, so its dependencies can never clash with Airflow's.
# openlineage-dbt adds dbt-ol, which runs dbt and then sends the lineage of each model; same
# OpenLineage version as the Airflow provider gets from the Airflow constraints file.
ARG DBT_CORE_VERSION=1.12.7
ARG DBT_TRINO_VERSION=1.12.0
ARG OPENLINEAGE_VERSION=1.53.0
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
        "dbt-core==${DBT_CORE_VERSION}" "dbt-trino==${DBT_TRINO_VERSION}" \
        "openlineage-dbt==${OPENLINEAGE_VERSION}"

# datacontract-cli for the data_contracts DAG, in a virtualenv of its own for the same reason.
ARG DATACONTRACT_CLI_VERSION=1.2.12
RUN python -m venv /home/airflow/datacontract-venv \
    && /home/airflow/datacontract-venv/bin/pip install --no-cache-dir \
        "datacontract-cli[postgres,trino,clickhouse]==${DATACONTRACT_CLI_VERSION}"
