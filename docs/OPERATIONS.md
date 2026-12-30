# Operations

How to run the pipeline on a schedule, see what it did, and recover when something breaks.

## The scheduled run

The schedule is a systemd user timer that calls `dbt-dlt run` once a day at 05:30 UTC.

**Install or update** on the machine that should run it:

```bash
deploy/systemd/install.sh --ref main
```

The script is safe to run again; that is also how a new version is deployed. It

1. clones the repository into `~/services/dbt-dlt`, separate from any folder you develop in,
   and checks out the requested branch, tag or commit;
2. creates the virtual environment from the lock file and installs the dbt packages;
3. writes `~/.config/dbt-dlt/env` if it does not exist (existing settings are kept);
4. installs `dbt-dlt.service` and `dbt-dlt.timer` and enables the timer.

The warehouse lives in `~/data/dbt-dlt/warehouse.duckdb`. All four locations can be changed
with environment variables; see the top of the script.

The timer runs while nobody is logged in only if lingering is enabled for the user:
`loginctl enable-linger $USER`.

**Day to day**

```bash
systemctl --user list-timers dbt-dlt.timer      # when it ran, when it runs next
systemctl --user start dbt-dlt.service          # run now
journalctl --user -u dbt-dlt.service -n 200     # the log of the last runs
systemctl --user disable --now dbt-dlt.timer    # stop the schedule
```

To use the command line against the scheduled warehouse, load its environment first:

```bash
set -a; . ~/.config/dbt-dlt/env; set +a
~/services/dbt-dlt/.venv/bin/dbt-dlt status
```

A DuckDB file has one writer. Do not start a run by hand while the timer's run is active, and
open the file read-only when you query it.

## Did it work?

`dbt-dlt status` lists the most recent runs with their status and, for a failed one, the
error. The exit code of every command is 0 on success and 1 on failure, so systemd marks a
failed run as failed.

To be told about a failure, set `DBT_DLT_ALERT_WEBHOOK` in the environment file to a Slack
incoming webhook, or any endpoint that accepts `{"text": "..."}`. A failed run posts its
run id and error there.

The audit tables answer the rest:

```sql
-- the last runs and what each step did
select run.started_at, run.status, step.step, step.status, step.detail
from meta.pipeline_runs as run
inner join meta.pipeline_run_steps as step on run.run_id = step.run_id
order by run.started_at desc, step.started_at;

-- what failed in the last dbt build
select node_name, resource_type, status, failures, message
from meta.dbt_node_results
where invocation_id = (
    select invocation_id from meta.dbt_invocations
    where command like 'build%' order by started_at desc limit 1
)
and status not in ('success', 'pass', 'no-op');

-- loads that did not reconcile
select * from meta.load_reconciliation where status <> 'ok';
```

A run that was killed leaves its row in `meta.pipeline_runs` on `running`. It needs no
cleanup; the next run starts from the data that was committed.

## When a run fails

The step that failed tells you where to look. In every case the next run starts from what is
actually in the warehouse, so most failures heal on their own once the cause is gone.

| Failed step | Usual cause | What to do |
| --- | --- | --- |
| `ingest:<source>` with `OpenMeteoError` | The API is down, refuses a parameter or the daily request limit is reached. | Nothing was loaded. The next run catches up. |
| `ingest:<source>` with `SchemaDriftError` | The API response no longer matches the source contract: a variable is missing, a new one appeared, or a unit changed. | Decide what the change means, then follow [Changing a source contract](#changing-a-source-contract). Runs keep failing until then, and nothing is loaded. |
| `ingest:<source>` with a contract violation from dlt | The code declares a column the raw table does not have. | A contract change was deployed without its rollout run. See the same section. |
| `reconcile:<source>` | The destination does not hold what was read. | Look at `meta.load_reconciliation`. Run `dbt-dlt ingest` again: the load is idempotent. If it persists, the merge key is not unique in the source. |
| `dbt:source freshness` | The newest raw data is more than 72 hours old. | Ingestion has been failing; fix that first. To work on old data on purpose, add `--no-freshness`. |
| `dbt:build` | A data test or a model failed. | Query `meta.dbt_node_results` as above. Everything behind the failing node was skipped, so gold still holds its last good state. Fix the cause, then `dbt-dlt transform`. |

A failed data test usually means the data changed, not the code. The raw tables hold what the
source sent; start there.

## Backfill

A backfill is the normal run with an explicit period:

```bash
dbt-dlt run --start-date 2023-01-01 --end-date 2023-12-31
```

It merges on the same keys as the daily run, so overlapping an already loaded period is
harmless. Long periods are split into requests of at most `max_days_per_request` days and
paced; a year of history for eight places takes two to three minutes.

The free Open-Meteo tier allows 10,000 weighted calls a day. A year of hourly data for one
place counts as roughly 26.

## Changing the configuration

Settings are in `.dlt/config.toml`. Deploy a change like any other: commit, then run
`install.sh` on the scheduling machine.

- **Add a place.** Find its id with `dbt-dlt geocode "Name" --country CC` and add it to
  `location_ids`. The next run loads its full history from `start_date`.
- **Remove a place.** Delete its id. Its data stays, and `dim_location.is_active` turns false.
- **Load earlier history.** Lowering `start_date` alone has no effect on places that are
  already loaded, because a run continues from the newest loaded day. Backfill the gap:
  `dbt-dlt run --start-date <new start> --end-date <day before the old start>`. Then lower
  `start_date` so a rebuilt warehouse loads the same period.
- **Widen the lookback.** Raise `lookback_days` if the source revises older days.

## Rebuilding

| Situation | Command |
| --- | --- |
| A model's logic changed and history must follow | `dbt-dlt transform --full-refresh --select <model>+` |
| An incremental model gained a column and old rows should have it | the same |
| Everything in silver and gold, from the raw tables | `dbt-dlt transform --full-refresh` |
| Everything, from the source | delete the data directory and run `dbt-dlt run` |

`--full-refresh` rebuilds incremental models from staging. It does not touch the snapshot:
`silver.ads_location_snapshot` is the only table that cannot be rebuilt from the raw tables,
because it records when each version of a place was first seen. Deleting the data directory
loses that history, and the forecast snapshots, which the API cannot serve again.

Back up the warehouse by copying the DuckDB file while no run is active.

## Changing a source contract

The raw tables are frozen on purpose: a run never adds or retypes a column on its own. To
change what a source loads:

1. Edit the contract (`variables.py` of the source), the staging model, and the models and
   YAML behind it. A new column in a gold model is a contract change there too.
2. Deploy.
3. Roll out the raw table change with one explicit run. To fill the new column for history
   as well, give it the period to load again:

   ```bash
   dbt-dlt ingest --resource weather_daily --allow-schema-change --start-date 2025-01-01
   ```

   Without `--start-date`, only the lookback window gets values and older rows stay null.
   Tables whose history the source cannot serve again, such as the forecast snapshots, always
   keep null in older rows.
4. Rebuild what depends on it: `dbt-dlt transform --full-refresh --select stg_openmeteo__weather_daily+`.

Removing a variable needs no rollout run: the column stays in the raw table and is null from
then on. A changed type is not handled by a flag; reload the table or alter it by hand.

## Upgrading dependencies

```bash
uv lock --upgrade-package dlt        # or dbt-core, dbt-duckdb, ...
make install
make check                           # linters, conventions, tests
uv run dbt-dlt run                   # a real run against the API
```

Upgrade dbt-core and its adapters together, and keep `require-dbt-version` in
`dbt/dbt_project.yml` in step with `pyproject.toml`. dbt packages are pinned exactly in
`dbt/packages.yml`; change the pin, then `uv run dbt-dlt dbt deps`.
