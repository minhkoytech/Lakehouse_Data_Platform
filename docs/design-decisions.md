# Design decisions

Why each part is there, and what it costs. The decisions of one area are with that area:
[Kubernetes](kubernetes.md#design-decisions), [Terraform](terraform.md#design-decisions),
[the streaming path](wallet-streaming.md#cdc-choices), and
[SLOs and alerts](observability.md#slos-and-alerts).

- **Iceberg REST catalog.** Every engine shares one catalog over HTTP, with no Hive Metastore.
  The Apache Iceberg REST fixture image is backed by SQLite, which is enough for one laptop. In
  production, Apache Polaris, Lakekeeper, AWS Glue or Unity Catalog would take its place.
  SQLite allows one writer at a time, so the catalog uses a single JDBC connection with a busy
  timeout. Without them, parallel hourly runs failed with `SQLITE_BUSY`.
- **Trino memory is set explicitly.** By default a query may use 30% of the heap. That was
  about 990 MB at 4 GB, too little for dbt on a day of 2024 data. Trino now has 6 GB and
  2 GB per query (`infra/trino/config.properties`).
- **RustFS instead of MinIO.** MinIO's community edition went source-only, and its repository
  was archived in April 2026. Every component uses the plain S3 API, so switching the storage
  only means changing an endpoint and credentials.
- **Spark Connect.** Airflow and your laptop use the thin `pyspark-client`. They need no JVM
  and are decoupled from Spark's classpath. The trade-offs: there is no RDD API, and Python
  UDFs need the same Python version on the client and the server.
- **HadoopFileIO through S3A in Spark.** Spark already needs S3A to read raw files. Iceberg
  reuses it, so only one AWS SDK sits on the classpath: the version Hadoop 3.4.1 was built
  against. On AWS, `S3FileIO` would be the better choice.
- **Fits a 32 GB laptop.** Profiles keep idle services off, and memory limits cap Trino and
  Spark at 6 GB each.
- **Security basics.** All ports are bound to `127.0.0.1`, and secrets live in a git-ignored
  `.env`.
- **Streaming lineage as code.** Flink and Debezium run continuously and have no runs for
  OpenLineage to report, so their lineage is a YAML file, checked against the SQL and the
  connector config by tests, instead of a plugin per engine.
- **Contracts in ODCS, tested where the data lives.** The Open Data Contract Standard keeps
  the contracts tool-neutral; datacontract-cli runs them in CI and against Postgres, Trino
  and ClickHouse every hour.
- **KubernetesExecutor on Kubernetes.** A pod per task isolates memory and failures and
  leaves nothing idle between runs, at the cost of 10 to 30 seconds of pod startup per task:
  a good trade for hourly batches, a poor one for many tasks of a few seconds.
- **Secrets out of Terraform's state.** Ephemeral variables and write-only arguments
  (Terraform 1.11) keep every secret out of plans and state files. The price is that
  Terraform cannot detect a secret changed by hand in the cluster.
