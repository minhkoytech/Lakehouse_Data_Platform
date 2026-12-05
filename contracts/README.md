# Data contracts

A data contract is the producer's written promise about a dataset: its fields and types,
the values they may take, how fresh it is, and who owns it. The files here follow the
[Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/) v3.2
and are tested with [datacontract-cli](https://cli.datacontract.com) 1.2.12.

| Contract | Producer | Consumers | Tested on |
|----------|----------|-----------|-----------|
| [wallet_transactions](wallet_transactions.odcs.yaml) | wallet application (Postgres `public.transactions`) | CDC to `lake.wallet.transactions`, analytics feed, reconciliation | `source` (Postgres), `lake` (Trino) |
| [wallet_analytics_feed](wallet_analytics_feed.odcs.yaml) | Flink job `wallet-analytics-feed` (topic `wallet.analytics.transactions`) | ClickHouse dashboards, fraud rules | `analytics` (ClickHouse) |

The batch side has no contract file: its datasets are dbt models, and dbt's own tests
(`dbt/models/*/_*.yml`) guard them on every build.

## Three places a contract is checked

1. **Before a change merges** (CI job `contracts`):
   - every contract is valid ODCS (`datacontract lint`);
   - a change that breaks consumers (a removed field, a changed type, a stricter rule)
     needs a new major version (`check_compatibility.py` runs `datacontract breaking`
     against the base commit's contract);
   - the source schema keeps the promise: CI builds a database from
     `wallet/initdb/00-schema.sql` and runs the transactions contract against it, so a
     migration that drops or retypes a promised column fails the pull request.
2. **Against the code** (`tests/test_contracts.py`): the Flink sink and the ClickHouse
   Kafka table declare exactly the feed's fields, and the Flink jobs read only fields the
   source contract promises. datacontract-cli cannot see SQL in a repository; these tests
   can.
3. **Against the live data, hourly** (DAG `data_contracts`): every contract on every
   server. Each check's result becomes a row of `lake.platform.data_contract_checks`; the
   data exporter turns the latest run into `data_contract_checks{contract,server,result}`,
   and Prometheus opens a ticket when a check fails (`DataContractViolated`) or when the
   tests stopped running (`DataContractNotTested`).

What writing the first contract found: `channel`, a column the schema evolution drill had
added under traffic, was read by three downstream jobs but missing from
`wallet/initdb/00-schema.sql`. A database created from the repository would have lacked a
column the pipeline depends on. The CI check failed on the old DDL; the column is declared
there now.

## Run the tests yourself

```powershell
pip install "datacontract-cli[postgres,trino,clickhouse]==1.2.12"
datacontract lint contracts/wallet_transactions.odcs.yaml
```

The servers in the contracts are the Docker service names, so the simplest way to test the
live stores is the DAG (`data_contracts` in Airflow), which runs on the same network. Its
credentials come from `DATACONTRACT_*` variables (`docker-compose.yml`, `x-airflow-common`).

```sql
-- the latest result of every check (Trino, localhost:8090)
SELECT contract_id, server, check_name, result, reason
FROM lake.platform.data_contract_checks
WHERE run_started_at > current_timestamp - INTERVAL '1' HOUR
ORDER BY result, contract_id, server;
```

## Changing a contract

- Adding an optional field, or loosening a rule, is compatible: raise the minor version.
- Removing or renaming a field, changing its type, or tightening a rule breaks consumers:
  raise the major version, and give consumers a way to move, such as a new topic or table
  next to the old one, before the old one changes.
- A tool quirk: on ClickHouse, datacontract-cli runs custom SQL rules through a temporary
  view, which the read-only user may not create. Rules there use the built-in metrics
  (`invalidValues`, `logicalTypeOptions.minimum`); custom SQL rules live in the source
  contract.
