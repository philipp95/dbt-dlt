# Adding a source

The orchestrator knows nothing about any particular API. It works from a registry of
`SourceSpec` objects, so a new source is added next to the existing one and nothing in the
orchestrator changes. This page lists what a source has to provide. The Open-Meteo source in
`src/dbt_dlt/sources/openmeteo/` is the worked example for every point.

## 1. The dlt source

Create a package `src/dbt_dlt/sources/<name>/` with a `@dlt.source` function. It must:

- **Declare its raw tables completely.** Every resource has a `primary_key`,
  `write_disposition="merge"` and explicit `columns` with data types. Nothing is left to type
  inference.
- **Freeze its schema.** Set
  `schema_contract={"tables": "evolve", "columns": "freeze", "data_type": "freeze"}` on the
  source.
- **Check what it receives.** Compare each response with the contract you declared and raise
  when it deviates. Do not rely on dlt alone for this: a brand-new table accepts any column.
- **Stamp `extracted_at`** on every row: one UTC timestamp for the whole run, stored without a
  time zone (`{"data_type": "timestamp", "timezone": False}`). dbt uses it for freshness and for
  incremental processing.
- **Load as received.** Type and parse, nothing more. Renaming, unit conversion, filtering
  and derived values belong in dbt.
- **Accept four runtime arguments** from the orchestrator, by keyword:

  | Argument | Use |
  | --- | --- |
  | `watermarks` | Newest loaded day per table and key. Continue from there, minus a lookback. |
  | `start_override`, `end_override` | A backfill period. When set, load exactly that. |
  | `stats` | Call `stats.record(table, row)` for every row you yield. |

  A source that always loads everything can ignore the first three.

Configuration comes from `.dlt/config.toml` under `[sources.<name>]`; give the arguments of
the source function a `dlt.config.value` default. Secrets go in `.dlt/secrets.toml` or
environment variables (`SOURCES__<NAME>__API_KEY`), with a `dlt.secrets.value` default.
Never commit them.

## 2. The spec

Describe the source and register it:

```python
# src/dbt_dlt/sources/<name>/__init__.py
from dbt_dlt.sources.base import SourceSpec

SPEC = SourceSpec(
    name="crm",                                   # pipeline "crm", raw dataset "raw_crm"
    description="CRM: accounts and contacts.",
    resources=("accounts", "contacts"),
    control_columns={"accounts": "annual_revenue", "contacts": "contact_id"},
    build=crm,                                    # the @dlt.source function
    read_watermarks=read_watermarks,              # optional
)
```

```python
# src/dbt_dlt/sources/__init__.py
REGISTRY = {spec.name: spec for spec in (OPENMETEO, CRM)}
```

`control_columns` names, per raw table, one numeric column. Its sum is compared between what
you extracted and what was loaded. An amount is ideal; a numeric key will do.

`read_watermarks` receives the dlt pipeline and returns `{table: {key: newest_day}}`. Read it
from the destination, as the Open-Meteo source does, rather than keeping state on the side:
then the watermark cannot disagree with the data.

`dbt-dlt sources` now lists the source, and `dbt-dlt run` loads and reconciles it.

## 3. The dbt models

Follow the layers; `make conventions` tells you when you did not.

1. **Sources.** `dbt/models/bronze/staging/<name>/_sources.yml` with `schema: raw_<name>`,
   `loaded_at_field: extracted_at`, freshness thresholds, an owner, and key tests.
2. **Staging.** One view per raw table, `stg_<name>__<entity>.sql`: rename, cast, state units.
   Add the schema to `dbt_project.yml`:

   ```yaml
   models:
     dbt_dlt:
       bronze:
         staging:
           <name>:
             +schema: bronze_<name>
             +tags: ['<domain>']
   ```

3. **ADS.** `ads_<entity>.sql` in `models/silver/ads/`. For data that only grows, keep the
   default incremental materialisation: declare `unique_key`, filter the input with
   `{{ changed_since_last_run('extracted_at') }}`, keep the latest row per key, and end the
   select list with `{{ audit_column() }}`. For small or late-changing data, set
   `materialized='table'`.
4. **Gold.** `dim_` and `fact_` models in `models/gold/marts/`. Use `surrogate_key_bigint` for
   keys, add the two special members to every dimension, resolve fact keys with
   `resolve_key`, and reuse the existing `dim_date` and `dim_time` rather than building new
   ones. Join a history-tracked dimension with `valid_at`.
5. **YAML.** A description for every model and column, the tests of the layer, and for gold
   an enforced contract with a data type on every column. Update the bus matrix in
   [ARCHITECTURE.md](ARCHITECTURE.md).

A source with personal data flags those columns in `_sources.yml` with
`config: {meta: {contains_pii: true}}` and carries the flag through the models.

## 4. Tests

Test the source against a stand-in for its API, not the API itself. `tests/conftest.py` has
the pattern: a fake session that answers requests deterministically and can be switched into
the awkward situations a real API produces. Cover at least:

- a first load, and a second run that adds no rows;
- a value revised by the source being merged;
- a response that breaks the contract stopping the run and loading nothing;
- the run after that recovering on its own.

`tests/test_registry.py` shows the smallest possible source and how to run it through the
orchestrator in a test.

## 5. Check

```bash
make check          # linters, conventions, tests
uv run dbt-dlt run  # the real thing
```
