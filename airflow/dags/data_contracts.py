"""Hourly data contract tests against the live stores (contracts/*.odcs.yaml).

One task per contract and server: datacontract-cli runs the contract's schema and quality
checks, the results go to lake.platform.data_contract_checks, and the task fails when a
check failed. Prometheus alerts on the stored results (DataContractViolated), so a broken
promise is seen without anyone watching Airflow.

CI runs the same contracts against the source DDL (.github/workflows/ci.yml, job contracts);
this DAG catches what only data shows, such as a bad value or a column dropped in production.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import dag, task

from jobs.lineage import clickhouse, lake, wallet_db

# (contract, server in that contract) -> the dataset the server serves, for lineage.
CHECKS = {
    ("wallet_transactions", "source"): wallet_db("transactions"),
    ("wallet_transactions", "lake"): lake("wallet.transactions"),
    ("wallet_analytics_feed", "analytics"): clickhouse("wallet.transactions"),
}
RESULTS = lake("platform.data_contract_checks")


@dag(
    dag_id="data_contracts",
    schedule="@hourly",
    start_date=datetime(2026, 12, 5, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    # No retries: a failed check fails again on the same data; the next hour tests anew.
    default_args={"retries": 0},
    tags=["contracts", "data-quality"],
    doc_md=__doc__,
)
def data_contracts():
    for (contract, server), dataset in CHECKS.items():

        @task(task_id=f"{contract}__{server}", inlets=[dataset], outlets=[RESULTS])
        def check(contract: str = contract, server: str = server) -> dict:
            from jobs.contracts import check_contract

            return check_contract(contract, server)

        check()


data_contracts_dag = data_contracts()
