# Microsoft Fabric Warehouse

DuckDB is the default destination. Fabric Warehouse is the second one, selected with one
environment variable. This page says how to use it and, just as important, how far it has
been verified.

## Status

**The Fabric target has never been run against a warehouse.** What is in place:

| Check | Status |
| --- | --- |
| dlt builds the `fabric` destination from the environment | tested (`tests/test_settings.py`) |
| The dbt project parses with the dbt-fabric adapter | checked in CI |
| Every model and test compiles to T-SQL without a connection | checked in CI (`make check-fabric`) |
| The compiled SQL is valid T-SQL according to sqlfluff's grammar | checked in CI |
| Contract data types translate to Fabric types (`timestamp` to `datetime2(6)`, `boolean` to `bit`, `integer` to `int`) | verified against dbt-fabric's type table |
| A load, a build or a test has executed on Fabric | **not done** |

So the SQL is free of DuckDB-only syntax, and the engine-specific parts (surrogate key hash,
hour extraction, type names) have Fabric implementations. Whether it all runs is an open
question until someone points it at a warehouse. Expect to fix something on the first run.

## Prerequisites

- A Fabric workspace with a Warehouse.
- A service principal that may create schemas and tables in that warehouse, for example the
  Contributor role on the workspace. Service principal access to Fabric must be enabled in
  the tenant.
- [Microsoft ODBC Driver 18 for SQL Server](https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server)
  on the machine that runs the pipeline.
- The optional dependencies: `make install-fabric`.

## Configuration

Both tools read the same variables. Put them in `.env`, or in the environment file of the
scheduled run:

```bash
DBT_DLT_DESTINATION=fabric
DBT_FABRIC_HOST=<workspace-guid>.datawarehouse.fabric.microsoft.com
DBT_FABRIC_DATABASE=<warehouse name>
DBT_SP_TENANT_ID=<tenant id>
DBT_SP_CLIENT_ID=<application id>
DBT_SP_CLIENT_SECRET=<secret>
```

Then run as usual: `dbt-dlt run`.

- dlt loads into the schemas `raw_openmeteo` and `meta` of the warehouse, and uses
  `raw_openmeteo_staging` and `meta_staging` while merging.
- dbt builds `raw_reference`, `bronze_openmeteo`, `bronze_reference`, `silver` and `gold` in
  the same warehouse. Sources and models share one database, so no cross-database query is
  needed.

One warehouse is one environment. Use a warehouse per environment and switch between them
with the variables above.

## What is different on Fabric

- **Timestamps** are `datetime2(6)` without a time zone, on both engines. The raw tables are
  declared that way on purpose, so values are identical.
- **Booleans** are `bit`. Models build flags with the `flag()` macro, which avoids the
  `true` and `false` literals T-SQL does not have.
- **Surrogate keys** use `hashbytes('SHA2_256', ...)`. The algorithm is the same on both
  engines, so keys built from text and integers should match. Keys built from a date or
  timestamp will differ, because each engine formats those as text in its own way. Keys are
  stable within an engine, which is what matters.
- **Loading.** dlt loads Fabric with insert statements by default. That is fine for this
  volume. For large loads, configure a OneLake staging area so dlt uses `COPY INTO`; see the
  dlt documentation for the Fabric destination. It is not wired in here.
- **Snapshots, merges and contracts** rely on dbt-fabric's implementations. They are the
  parts most worth watching on a first run.

## First run checklist

1. `uv run dbt-dlt dbt debug` connects.
2. `uv run dbt-dlt ingest` creates and fills the five raw tables, and reconciles.
3. `uv run dbt-dlt transform` builds and tests everything.
4. A second `uv run dbt-dlt run` exercises the merge into the incremental models and the
   snapshot.
5. The row counts in `gold` equal those of a DuckDB run over the same period.

When it has passed, update the status table above.

## Keeping it honest

`make check-fabric` runs in CI on every push:

```bash
make install-fabric
make check-fabric
```

It compiles the whole project for the `fabric` target with no connection and parses the
result as T-SQL. A model that uses `::` casts, `interval` arithmetic or another DuckDB-only
construct fails it. Write such logic as a macro in `dbt/macros/portable_sql.sql` with a
`fabric__` implementation instead.
