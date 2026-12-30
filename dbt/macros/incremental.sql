{#-
    The filter every incremental model applies to its input.

    On an incremental run it keeps the rows of every extraction newer than the
    newest one the model already holds. All rows of one load share one
    `extracted_at`, and a model's merge is a single transaction, so "newer than
    what I hold" is exact: nothing is skipped and nothing is processed twice.

    Late changes in the source are not this filter's job. The ingestion re-reads
    a lookback window from the API on every run, and the rows it merges get a
    new `extracted_at`, which this filter then picks up. `incremental_lookback_days`
    adds an overlap on top for anyone who wants a safety margin; the merge on the
    unique key makes the overlap harmless.

    On the first run and on --full-refresh there is no filter: everything is
    rebuilt from staging, which is the recovery path.

    The variable `assume_incremental` renders the filter without asking the
    warehouse whether the table exists. It is only for compiling the project
    with no warehouse at hand (see `make check-fabric`); leave it off for runs.

    Usage:
        select * from {{ ref('stg_...') }}
        {{ changed_since_last_run('extracted_at') }}
-#}
{% macro changed_since_last_run(column) -%}
    {%- if var('assume_incremental', false) or is_incremental() %}
    where {{ column }} > (
        select
            {{ dbt.dateadd(
                'day',
                -1 * var('incremental_lookback_days'),
                'coalesce(max(' ~ column ~ '), ' ~ dbt_dlt.validity_floor() ~ ')'
            ) }}
        from {{ this }}
    )
    {%- endif %}
{%- endmacro %}
