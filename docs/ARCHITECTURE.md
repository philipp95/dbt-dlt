# Architecture

This is the reference document for the framework: what the layers are, which tool owns what,
the patterns used between layers, and the conventions every object follows. When code and
this document disagree, one of them has a bug.

- [Principles](#principles)
- [Layers](#layers)
- [Ingestion](#ingestion)
- [Transformation](#transformation)
- [Keys and special members](#keys-and-special-members)
- [History tracking](#history-tracking)
- [Audit](#audit)
- [Naming](#naming)
- [The reference model](#the-reference-model)
- [Quality gates](#quality-gates)
- [Destinations and environments](#destinations-and-environments)
- [Security and governance](#security-and-governance)
- [Known limits](#known-limits)

## Principles

1. **Extract and load as received, transform in the warehouse.** The ingestion parses and
   types the data. It applies no business rule. Everything that is a decision lives in dbt,
   where it is versioned, tested and visible in the lineage.
2. **Every load can run twice.** Raw tables are merged on their natural key, models are
   rebuilt or merged on a unique key. A rerun after a failure converges to the same result.
3. **Data flows one way.** Source, raw, staging, intermediate and ADS, gold. No layer reads a
   layer behind it, and only staging reads a source.
4. **A change in the source is a decision, not an accident.** New columns, missing columns and
   changed units stop the run.
5. **What a run did is data.** Runs, steps, reconciliations and node results are rows in the
   warehouse, not lines in a log file.
6. **One implementation per rule.** Surrogate keys, special members, history joins and the
   incremental filter are macros. A model calls them; it does not restate them.

## Layers

| Layer | Schema | Built by | Materialised as | Responsibility |
| --- | --- | --- | --- | --- |
| Raw | `raw_<source>` | dlt | tables, merged | The source as received: same names, typed, complete history of what was loaded. |
| Reference data | `raw_reference` | dbt seed | table | Small, versioned code lists. |
| Bronze: staging | `bronze_<source>` | dbt | views | One model per raw table. Rename, cast, state units. No joins, no filters, no rules. |
| Silver: intermediate | `silver` | dbt | views | Joins and reshaping that prepare an ADS model. |
| Silver: ADS | `silver` | dbt | incremental or table | Integrated, quality-checked entities with business rules applied. Reusable on their own. |
| Silver: snapshot | `silver` | dbt snapshot | table | Version history of an ADS entity. |
| Gold: marts | `gold` | dbt | tables with enforced contracts | The star schema consumers read: surrogate keys, special members, conformed dimensions. |
| Audit | `meta` | dlt | tables, merged | What every run did. |

Rules that follow from the responsibilities, each enforced by `dbt/dbt-bouncer.yml`:

- Only staging reads a source or a seed, and each source table has exactly one staging model.
- Intermediate reads staging and intermediate. ADS reads staging, intermediate and ADS.
- Gold reads ADS. A fact also reads the dimensions it resolves its keys against.

Staging is the rebuild point: every model behind it can be rebuilt from the raw tables
without calling the source again. The raw tables are complete replicas maintained by dlt's
merge, so staging can be a plain view. A landing layer of increments, which some platforms
need in front of staging, is therefore not part of this framework.

## Ingestion

Code: `src/dbt_dlt/sources/`. One sub-package per source, registered in
`src/dbt_dlt/sources/__init__.py`.

**The source contract.** `variables.py` lists, per raw table, the variables requested, the unit
the API must report for each and the column type. The parser compares every response with it:
a missing variable, an unexpected one, a different unit, a non-numeric value or arrays of
unequal length raise an error before anything is loaded. On top of that, dlt is configured to
freeze the columns and types of existing raw tables.

**Idempotent merge.** Every resource has a primary key and the `merge` write disposition.
Loading the same data again replaces rows, it never adds them.

**The watermark is the data.** A run asks the destination for the newest loaded day per table
and place and continues from there. Nothing is stored on the side, so the watermark cannot
run ahead of a load that failed, and a warehouse that was deleted simply loads from the
configured start again.

**Lookback.** Recent days are revised by the source when reanalysis replaces preliminary
values. Each run re-reads `lookback_days` (default 7) behind the watermark and merges them.

**Backfill.** `--start-date` and `--end-date` replace the incremental window. It is the same
code path as the scheduled run.

**Days without data.** A time step where every variable is null is not loaded. The watermark
stays behind it and the next run asks again.

**Failed loads are re-extracted.** A run first discards any load package a previous run left
behind. Extraction is cheap and deterministic here; resuming a half-processed package is not
worth the ways it can go wrong.

**Pacing.** Requests are weighted the way the API counts them (more than 10 variables or
more than two weeks count as several calls) and spaced to stay under the free tier's limit
per minute. A rate-limit response is waited out and retried.

**Reconciliation.** While extracting, each resource counts its rows and sums one control
column. After the load, both are compared with what the destination holds for that load. A
difference fails the run before dbt starts. The result of every comparison is kept in
`meta.load_reconciliation`.

What the ingestion deliberately does not do: rename columns to business names, convert
units, derive values or filter rows. Those belong in dbt.

## Transformation

Code: `dbt/`.

**Staging** is mechanical. It renames to business names with the unit in the name
(`temperature_2m_max` becomes `temperature_max_c`), casts to the project's types and nothing
else.

**ADS** is where rules live: derived measures, flags, the soft-delete of a place, the join of
a forecast to the observation that verifies it. Thresholds are project variables in
`dbt_project.yml`, not literals in SQL.

**Incremental models** follow one contract:

- `unique_key` is declared, the strategy is `merge`, `on_schema_change` is `append_new_columns`.
- The input is filtered by the `changed_since_last_run` macro: rows of every extraction newer
  than the newest one the model already holds. All rows of one load share one `extracted_at`
  and a merge is a single transaction, so this is exact.
- The input is reduced to the latest version of each key before merging.
- Late changes are the ingestion's job: the lookback re-reads them and gives them a new
  `extracted_at`, which the filter then picks up.
- Source deletes do not occur in this data. A place removed from the configuration is kept
  and flagged `is_active = false`.
- The recovery path is `--full-refresh`: the model is rebuilt from staging.

A model is incremental when its input only grows (the daily and hourly observations). It is a
plain table when it is small or when its rows change long after they were loaded (the
forecast verification, which changes on the day the observation arrives).

**Gold** makes the modelling commitments: grain, surrogate keys, special members, conformed
dimensions. It adds no business rule of its own. Gold models are tables, not views, because
they are the interface a BI model reads directly.

## Keys and special members

- **Dimension keys** are 64-bit integers from the `surrogate_key_bigint` macro: a SHA-256 of
  the normalised natural key, cut to 7 bytes. They are deterministic, so the same row gets
  the same key on every run and in every environment of an engine.
- **`dim_date`** is keyed by the date as an integer, `YYYYMMDD`. **`dim_time`** is keyed by
  the hour, 0 to 23.
- **Facts carry a hashed key too**, as their first column, built from the grain. The grain
  columns are tested for uniqueness as well. The fact key is a row handle for the warehouse;
  it has no use in a semantic model and should not be loaded into one.
- **Natural keys stay.** Dimensions keep their business key next to the surrogate key, and
  facts keep the business keys they were resolved from (`location_id`, `weather_code`), so a
  row can always be traced and re-resolved.
- **Special members.** Every dimension holds two extra rows: key `-1` for *not applicable*
  (the fact has no value for this dimension) and `-2` for *unknown* (the fact has a value the
  dimension does not know). A fact foreign key is therefore never null. Use the macros
  `not_applicable_key()`, `unknown_key()` and `resolve_key()`, never the literals.

An unknown member is reported, not fatal. A weather code missing from the reference data
puts the fact row on `-2` and raises a warning from the relationship test in ADS.

## History tracking

`dim_location` is a slowly changing dimension of type 2. It shows the pattern for any
dimension whose history matters.

- The history is captured by a dbt snapshot of the ADS entity (`ads_location_snapshot`),
  using the `check` strategy on the tracked columns.
- Gold conforms the snapshot's columns to the project's names: `valid_from` (inclusive),
  `valid_to` (exclusive, null for the current version) and `is_current`.
- **The first version starts at 1900-01-01**, not at the moment it was loaded. Otherwise
  every fact older than the first load would miss the dimension. The macro `validity_floor()`
  holds that date.
- The surrogate key is a hash of the natural key and `valid_from`, so each version has its
  own key and the first version's key survives a rebuild of the snapshot.
- **Facts join on the version valid at the time of the event**, through the `valid_at` macro.
  Never join a versioned dimension on `is_current`: that assigns all of history to today's
  version.
- Each attribute has a type, and only attributes whose history changes an analysis are
  versioned:

| Attribute | Type | Why |
| --- | --- | --- |
| `latitude`, `longitude`, `elevation_m`, `timezone_name` | 2, new version | They decide which weather grid cell and which clock a place maps to. |
| `population` | 2, new version | Per-capita figures must use the population of the time. |
| `location_name`, `country_*`, `region_name`, `district_name`, `feature_code` | 1, overwrite | Renames and corrections. Every version shows the current value. |
| `is_active` | 1, overwrite | The current state of the configuration. |

The other three dimensions are type 1.

## Audit

A row carries one audit column:

| Column | Meaning |
| --- | --- |
| `dbt_invocation_id` | Id of the dbt invocation that last wrote the row. Stamped in the ADS model that materialises the row, passed through unchanged by gold. Null on special members. |

Everything else is found by joining that id to the `meta` schema:

| Table | One row per | Holds |
| --- | --- | --- |
| `meta.dbt_invocations` | dbt command the framework ran | command, target, dbt version, status, start, end, node counts, the run it belongs to |
| `meta.dbt_node_results` | model, test, seed, snapshot or source per invocation | status, timing, rows affected, test failures, message, schema and relation |
| `meta.pipeline_runs` | framework run | command, environment, destination, status, start, end, error, git commit, framework version |
| `meta.pipeline_run_steps` | step of a run | ingest, reconcile, freshness, build: status, timing, detail |
| `meta.load_reconciliation` | raw table per run | dlt load id, rows extracted, normalised and loaded, control totals, verdict |

When was this row written, by which code, and from which load?

```sql
select
    fact.location_id,
    fact.date_key,
    invocation.started_at as written_at,
    run.git_sha,
    reconciliation.load_id,
    reconciliation.rows_loaded
from gold.fact_weather_daily as fact
inner join meta.dbt_invocations as invocation
    on fact.dbt_invocation_id = invocation.invocation_id
inner join meta.pipeline_runs as run
    on invocation.run_id = run.run_id
left join meta.load_reconciliation as reconciliation
    on run.run_id = reconciliation.run_id and reconciliation.table_name = 'weather_daily';
```

Two things to know when reading it:

- Rows inside the ingestion lookback window are extracted again on every run, so they are
  rewritten and carry the id of the latest run. Older rows keep the id of the run that last
  touched them.
- Only runs started through `dbt-dlt` are recorded. A bare `dbt build` during development
  stamps its invocation id on the rows it writes, but leaves no row in `meta`.

Raw rows carry dlt's own `_dlt_load_id`, which joins to `raw_<source>._dlt_loads`.

## Naming

**Models**

| Layer | Pattern | Example |
| --- | --- | --- |
| Staging | `stg_<system>__<entity>` | `stg_openmeteo__weather_daily` |
| Intermediate | `int_<subject>_<action>` | `int_weather_forecasts_joined_to_actuals` |
| ADS | `ads_<entity>` | `ads_weather_daily` |
| Snapshot | `ads_<entity>_snapshot` | `ads_location_snapshot` |
| Gold dimension | `dim_<entity>` | `dim_location` |
| Gold fact | `fact_<process>` | `fact_weather_daily` |

Folders: `models/bronze/staging/<system>/`, `models/silver/intermediate/`, `models/silver/ads/`,
`models/gold/marts/`. Each folder has its own `_models.yml`; sources are declared in
`_sources.yml` next to the staging models that read them. Definitions shared by several
models are doc blocks in `models/_docs.md`.

**Columns**

- lower snake case, everywhere.
- A measure names its unit: `_c`, `_mm`, `_cm`, `_kmh`, `_s`, `_pct`, `_hpa`, `_ugm3`, `_deg`, `_m`.
- A surrogate key ends in `_key`, a natural key in `_id` or `_code`.
- A flag starts with `is_` and is a boolean.
- A timestamp ends in `_at`, a date in `_date`. Timestamps are stored without a time zone and
  are UTC, unless the name says otherwise: `sunrise_local_at` is on the place's wall clock.
- A history-tracked dimension has `valid_from`, `valid_to`, `is_current`.
- The audit column is `dbt_invocation_id`, last in the table.

**Types**

Measures are `decimal(18, 4)`, so sums are exact and reconcile between layers. Keys are
`bigint`, except `date_key` and `time_key`, which are `integer`.

## The reference model

Source: Open-Meteo. Geocoding for the places, the archive API for observed weather, the
forecast API for daily forecast snapshots, the air quality API for pollutants.

```mermaid
flowchart LR
    subgraph raw [raw_openmeteo, loaded by dlt]
        r1[locations]
        r2[weather_daily]
        r3[weather_hourly]
        r4[weather_forecast_daily]
        r5[air_quality_hourly]
    end
    seed[seed: wmo_weather_codes]

    r1 --> s1[stg_openmeteo__locations] --> a1[ads_location] --> snap[ads_location_snapshot] --> d1[dim_location]
    a1 --> d1
    r2 --> s2[stg_openmeteo__weather_daily] --> a2[ads_weather_daily] --> f1[fact_weather_daily]
    r3 --> s3[stg_openmeteo__weather_hourly] --> a3[ads_weather_hourly] --> f2[fact_weather_hourly]
    r4 --> s4[stg_openmeteo__weather_forecast_daily] --> i1[int_weather_forecasts_joined_to_actuals]
    s2 --> i1 --> a4[ads_weather_forecast_daily] --> f3[fact_weather_forecast_daily]
    r5 --> s5[stg_openmeteo__air_quality_hourly] --> a5[ads_air_quality_hourly] --> f4[fact_air_quality_hourly]
    seed --> s6[stg_reference__wmo_weather_codes] --> a6[ads_weather_code] --> d2[dim_weather_code]
```

`dim_date` and `dim_time` are generated. Every fact also reads the dimensions it resolves
its keys against; those edges are left out of the picture.

**Bus matrix**

| Fact | Grain: one row per | `dim_location` | `dim_date` | `dim_time` | `dim_weather_code` |
| --- | --- | :---: | :---: | :---: | :---: |
| `fact_weather_daily` | place and local calendar day | x | x | | x |
| `fact_weather_hourly` | place and UTC hour | x | x | x | x |
| `fact_air_quality_hourly` | place and UTC hour | x | x | x | |
| `fact_weather_forecast_daily` | place, forecast issue day and target day | x | x, twice | | x |

`dim_date` plays two roles in the forecast fact: `forecast_date_key` is the day the forecast
was issued, `target_date_key` the day it is for. It is one physical table. A Power BI model
that needs both roles active at once loads it twice.

**Clocks.** Hourly facts are per UTC hour: `date_key` and `time_key` are the UTC date and
hour. Daily facts are per calendar day on the place's own clock, which is how the source
aggregates them when asked. The two grains are therefore not sums of each other.

**Forecast verification.** Each run stores today's forecast for the coming days. A forecast
row is verified once the observation for its target day has been loaded: the `actual_*` and
`*_error_*` columns are null until then, and `is_verified` says which rows have them. Errors
are forecast minus actual.

Consumers are declared as exposures in `models/gold/_exposures.yml`, and
`dbt/selectors.yml` has a selector per exposure, so a schedule can refresh exactly what one
consumer needs.

## Quality gates

| Gate | Where | Stops |
| --- | --- | --- |
| Source contract | the parser, on every response | a changed API |
| Frozen raw schema | dlt | a column or type change in an existing raw table |
| Reconciliation | after every load | lost, duplicated or altered rows |
| Source freshness | `dbt source freshness`, before the build | stale data (warn after 36 hours, error after 72) |
| Data tests | `dbt build`, 153 tests | bad data, as early as the layer that can detect it |
| Contracts | gold models | a changed column or type in the published interface |
| Conventions | `dbt-bouncer`, in CI | models that break naming, layering, documentation or test rules |
| SQL and Python linting | `sqlfluff`, `ruff`, in CI | style drift |
| Fabric SQL check | `make check-fabric`, in CI | SQL that only DuckDB understands |

The tests follow the layers:

- **Sources and staging:** keys not null and unique, value ranges.
- **ADS:** keys, references between entities, and reconciliation with staging by row count and
  control total.
- **Gold:** keys, the grain, every foreign key against its dimension, special members present,
  row count equal to the ADS model, and for the history-tracked dimension exactly one current
  version per key and no overlapping versions.

`dbt build` runs tests in dependency order. When a test on a staging view fails, nothing
behind it is built: gold keeps its last good state.

## Destinations and environments

| | DuckDB | Fabric Warehouse |
| --- | --- | --- |
| Selected by | `DBT_DLT_DESTINATION=duckdb` (default) | `DBT_DLT_DESTINATION=fabric` |
| dlt destination | `duckdb` | `fabric` |
| dbt target | `duckdb` | `fabric` |
| Used for | development, CI, the scheduled run | see [FABRIC.md](FABRIC.md) |

dlt and dbt read the same environment variables, so they always point at the same place.

An environment is a warehouse: one DuckDB file, or one Fabric warehouse. Schemas are named
after their layer in every environment and carry no environment prefix. `DBT_DLT_ENV` is a
label written to the audit tables.

The SQL is engine-neutral. Where engines differ, a macro in `dbt/macros/portable_sql.sql`
hides the difference, and types come from dbt's `type_*` macros. A model that needs
engine-specific SQL gets a dispatched macro, not an `if` in the model.

## Security and governance

- **No secrets in the repository.** Credentials are environment variables. `.env`,
  `.dlt/secrets.toml` and the data directory are git-ignored.
- **Identity.** The DuckDB target needs none. The Fabric target authenticates as a service
  principal, for dlt and dbt alike; grant it only the warehouse it loads.
- **Data classification.** The reference data is public weather data and holds nothing
  personal. A source that does must flag its columns (`meta: {contains_pii: true}`) in
  `_sources.yml` and carry the flag through the models.
- **Outbound traffic.** The framework calls the source APIs and, if configured, the alert
  webhook. The usage statistics of dlt and dbt are switched off.
- **Lineage and audit.** dbt's manifest holds the lineage; `make docs` renders it. The `meta`
  schema holds the audit trail. CI uploads the dbt artifacts of every run.
- **Access by layer.** Consumers read `gold`. `silver` is for engineers and for consumers who
  need a clean entity without a modelling commitment. `raw_*`, `bronze_*` and `meta` are for
  the platform team.

## Known limits

- **The Fabric target has never been executed.** It is parsed, compiled and syntax-checked in
  CI. See [FABRIC.md](FABRIC.md).
- **Version boundaries of `dim_location` are UTC instants** taken from the warehouse clock,
  while daily facts are dated on the place's local calendar. A fact within a few hours of a
  change can resolve to the neighbouring version.
- **Forecast history starts with the first run.** The forecast API serves today's forecast
  only, so past snapshots cannot be backfilled.
- **`dim_date` ends on 31 December of next year** and starts at `dim_date_start`. A fact
  outside that range fails its relationship test, which is the signal to move the start.
- **`dbt_invocation_id` says who wrote a row last**, not who created it. See [Audit](#audit).
- **One writer at a time.** A DuckDB file is opened by one process. Do not run two
  `dbt-dlt` commands against the same file at once.
