# dbt-dlt

A data integration framework that combines [dlt](https://dlthub.com) for ingestion and
[dbt](https://www.getdbt.com) for transformation. One repository takes data from an external
API to tested, documented, contracted star-schema tables, and keeps an audit trail of every
run.

It ships with a complete reference pipeline on the public [Open-Meteo](https://open-meteo.com)
weather APIs, so everything in it can be run, read and copied.

## What you get

- **Ingestion with a contract.** A dlt source that declares which variables it requests and
  which units it expects. A response that deviates stops the run; a raw table never changes
  shape silently.
- **Loads that can always be rerun.** Every raw table is merged on its natural key. The
  incremental start is read from the data already loaded, recent days are re-read to pick up
  revisions, and a backfill is the same run with explicit dates.
- **Reconciliation.** After each load, row counts and a control total are compared with what
  the API returned.
- **A layered dbt project.** Bronze staging views, silver integrated models (ADS), and a gold
  star schema with enforced contracts, surrogate keys, special dimension members and a
  history-tracked dimension.
- **An audit trail.** Rows carry one audit column, `dbt_invocation_id`. Everything else about
  a run is in queryable tables in a `meta` schema.
- **Guard rails.** 153 dbt data tests, convention checks on naming, layering and documentation,
  SQL and Python linting, an offline Python test suite, and CI that runs all of it.
- **Two destinations.** DuckDB by default: no infrastructure, runs anywhere. Microsoft Fabric
  Warehouse as a second target. See [the status of the Fabric target](docs/FABRIC.md).

## Quick start

You need [uv](https://docs.astral.sh/uv/) and git. uv installs the right Python.

```bash
git clone https://github.com/philipp95/dbt-dlt.git
cd dbt-dlt
make install        # virtual environment from the lock file, dbt packages
make run            # ingest from Open-Meteo, reconcile, build and test all models
make status         # the run you just did
```

The first run loads two years of history for eight cities and takes a few minutes, because
requests are paced to stay within the limits of the free API. Later runs take seconds. For a
quick look, load less:

```bash
SOURCES__OPENMETEO__START_DATE=2026-12-01 uv run dbt-dlt run
```

The warehouse is a DuckDB file in `data/warehouse.duckdb`. Query it with any DuckDB client:

```sql
select
    location.location_name,
    calendar.year_month_number,
    round(avg(fact.temperature_mean_c), 1) as mean_temperature_c,
    sum(fact.precipitation_mm) as precipitation_mm
from gold.fact_weather_daily as fact
inner join gold.dim_location as location on fact.location_key = location.location_key
inner join gold.dim_date as calendar on fact.date_key = calendar.date_key
group by all
order by 1, 2;
```

## How a run works

```mermaid
flowchart LR
    api[Open-Meteo APIs] -->|dlt: extract, type, merge| raw[(raw_openmeteo)]
    raw -->|reconcile with the API| gate{match?}
    gate -->|yes| bronze[bronze: staging views]
    gate -->|no| stop([run fails])
    bronze --> silver[silver: intermediate, ADS, snapshot]
    silver --> gold[gold: dimensions and facts]
    gold --> consumers[semantic models, analyses]
    raw -.-> meta[(meta: audit tables)]
    gold -.-> meta
```

`dbt-dlt run` does this in order:

1. **Ingest.** dlt loads the raw tables.
2. **Reconcile.** Rows and a control total per table are compared with the API responses.
3. **Check freshness.** dbt verifies that the raw data is recent.
4. **Build and test.** dbt builds every model in dependency order and tests it. A failing
   test stops everything downstream of it.
5. **Audit.** The run, its steps, the reconciliation and every dbt node result are written to
   the `meta` schema, also when the run fails.

## Commands

| Command | What it does |
| --- | --- |
| `dbt-dlt run` | The full run above. This is what the schedule calls. |
| `dbt-dlt ingest` | Steps 1 and 2 only. |
| `dbt-dlt transform` | Steps 3 to 5 on the data already loaded. |
| `dbt-dlt run --start-date 2024-01-01 --end-date 2024-12-31` | Backfill a period. |
| `dbt-dlt transform --full-refresh` | Rebuild incremental models from staging instead of merging into them. |
| `dbt-dlt run --selector weather_semantic_model_refresh` | Build only what one consumer needs. |
| `dbt-dlt status` | The most recent runs. |
| `dbt-dlt sources` | The registered sources and their raw tables. |
| `dbt-dlt geocode "Ghent" --country BE` | Find the id of a place to add to the configuration. |
| `dbt-dlt dbt <anything>` | Any dbt command with the project's directories and target. |

Run them with `uv run`, for example `uv run dbt-dlt status`. `make help` lists the shortcuts,
including `make check`, which runs everything CI checks.

## Layout

```
.dlt/config.toml            which places and how much history to load
src/dbt_dlt/
    cli.py                  the dbt-dlt command
    orchestrator.py         one run, end to end
    reconciliation.py       load versus source
    runlog.py               the audit tables in meta
    dbt_runner.py           runs dbt, reads its artifacts
    sources/
        base.py             what the framework needs to know about a source
        openmeteo/          the reference source: contract, client, parser, resources
dbt/
    models/bronze/staging   one view per raw table: rename, cast, nothing else
    models/silver           intermediate models and integrated entities (ADS)
    models/gold/marts       dim_ and fact_ tables with enforced contracts
    snapshots               history of the location attributes
    macros                  surrogate keys, special members, history joins, portable SQL
    dbt-bouncer.yml         the conventions, as executable checks
deploy/systemd              the daily schedule as a systemd user timer
tests                       Python tests against a stubbed API
docs                        architecture, operations, extending, Fabric
```

## Documentation

- [Architecture](docs/ARCHITECTURE.md): layers, patterns, naming, keys, audit, the reference model.
- [Operations](docs/OPERATIONS.md): scheduling, monitoring, recovery, backfills, changing the configuration.
- [Adding a source](docs/ADDING_A_SOURCE.md): what a new source has to provide.
- [Fabric Warehouse](docs/FABRIC.md): the second target, and what has and has not been verified.

## Licence

The code in this repository is licensed under the [Apache License 2.0](LICENSE).

The licence covers the code, not the data it loads. The reference pipeline reads the
Open-Meteo APIs, which are free for non-commercial use and licensed under
[CC BY 4.0](https://open-meteo.com/en/licence). If you publish anything built on that data,
credit Open-Meteo. For commercial work, use a source of your own or an Open-Meteo API plan.
