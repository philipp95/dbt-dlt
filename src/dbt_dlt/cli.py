"""Command line entry point: `dbt-dlt`."""

from __future__ import annotations

import logging
import sys
from datetime import date, datetime
from typing import Any

import click

from dbt_dlt import __version__
from dbt_dlt.settings import META_DATASET, SettingsError, load_settings

logger = logging.getLogger("dbt_dlt")


class _Date(click.ParamType):
    name = "date"

    def convert(self, value: Any, param: Any, ctx: Any) -> date:
        if isinstance(value, date):
            return value
        try:
            return date.fromisoformat(value)
        except ValueError:
            self.fail(f"{value!r} is not a date in YYYY-MM-DD format", param, ctx)


DATE = _Date()


def _configure_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        stream=sys.stderr,
    )


def _run(command: str, **options: Any) -> None:
    from dbt_dlt.orchestrator import RunFailed, RunOptions, execute

    settings = load_settings()
    try:
        summary = execute(settings, RunOptions(command=command, **options))
    except RunFailed as exc:
        click.echo(f"FAILED: {exc}", err=True)
        sys.exit(1)
    click.echo(f"Run {summary.run_id} succeeded.")
    for step in summary.steps:
        click.echo(f"  {step.step:<24} {step.status:<10} {step.detail or ''}")
    for result in summary.reconciliations:
        table = f"{result.source_name}.{result.table_name}"
        click.echo(
            f"  reconciled {table:<34} "
            f"extracted {result.rows_extracted:>7}  loaded {result.rows_loaded:>7}  {result.status}"
        )


def _ingest_options(function: Any) -> Any:
    for option in (
        click.option(
            "--allow-schema-change",
            is_flag=True,
            help="Let this run add new columns to existing raw tables, after a deliberate "
            "change of a source contract. Without it such a change stops the run.",
        ),
        click.option(
            "--end-date",
            type=DATE,
            help="Load history up to this day instead of the newest complete day.",
        ),
        click.option(
            "--start-date",
            type=DATE,
            help="Backfill: load history from this day instead of the incremental start.",
        ),
        click.option(
            "--resource",
            "resources",
            multiple=True,
            help="Load only this raw table. Repeat for several. Default: all.",
        ),
        click.option(
            "--source",
            "sources",
            multiple=True,
            help="Load only this source. Repeat for several. Default: all registered sources.",
        ),
    ):
        function = option(function)
    return function


def _transform_options(function: Any) -> Any:
    for option in (
        click.option(
            "--no-freshness",
            is_flag=True,
            help="Skip the source freshness check, for example when rebuilding on old local data.",
        ),
        click.option(
            "--full-refresh",
            is_flag=True,
            help="Rebuild incremental models from staging instead of merging into them.",
        ),
        click.option("--select", "select", multiple=True, help="dbt node selection, as in dbt."),
        click.option("--selector", help="A named selector from dbt/selectors.yml."),
    ):
        function = option(function)
    return function


def _dbt_args(select: tuple[str, ...], selector: str | None) -> tuple[str, ...]:
    if select and selector:
        raise click.UsageError("Use either --select or --selector, not both.")
    if selector:
        return ("--selector", selector)
    if select:
        return ("--select", *select)
    return ()


def _check_selection(sources: tuple[str, ...], resources: tuple[str, ...]) -> None:
    from dbt_dlt.orchestrator import select_sources
    from dbt_dlt.sources import REGISTRY

    try:
        select_sources(REGISTRY, sources, resources)
    except ValueError as exc:
        raise click.UsageError(str(exc)) from exc


@click.group(context_settings={"help_option_names": ["-h", "--help"]})
@click.version_option(__version__, prog_name="dbt-dlt")
@click.option("-v", "--verbose", is_flag=True, help="Log at debug level.")
def main(verbose: bool) -> None:
    """Ingest with dlt, transform with dbt, and keep an audit trail of both."""
    _configure_logging(verbose)


@main.command()
@_ingest_options
@_transform_options
def run(
    sources: tuple[str, ...],
    resources: tuple[str, ...],
    start_date: date | None,
    end_date: date | None,
    allow_schema_change: bool,
    select: tuple[str, ...],
    selector: str | None,
    full_refresh: bool,
    no_freshness: bool,
) -> None:
    """Ingest, reconcile, then build and test all models. This is the scheduled run."""
    _check_selection(sources, resources)
    _run(
        "run",
        sources=sources,
        resources=resources,
        start_date=start_date,
        end_date=end_date,
        allow_schema_change=allow_schema_change,
        full_refresh=full_refresh,
        check_freshness=not no_freshness,
        dbt_args=_dbt_args(select, selector),
    )


@main.command()
@_ingest_options
def ingest(
    sources: tuple[str, ...],
    resources: tuple[str, ...],
    start_date: date | None,
    end_date: date | None,
    allow_schema_change: bool,
) -> None:
    """Load the raw tables with dlt and reconcile them. No dbt."""
    _check_selection(sources, resources)
    _run(
        "ingest",
        transform=False,
        sources=sources,
        resources=resources,
        start_date=start_date,
        end_date=end_date,
        allow_schema_change=allow_schema_change,
    )


@main.command()
@_transform_options
def transform(
    select: tuple[str, ...], selector: str | None, full_refresh: bool, no_freshness: bool
) -> None:
    """Check freshness, then build and test the dbt models on the data already loaded."""
    _run(
        "transform",
        ingest=False,
        full_refresh=full_refresh,
        check_freshness=not no_freshness,
        dbt_args=_dbt_args(select, selector),
    )


@main.command(context_settings={"ignore_unknown_options": True})
@click.argument("dbt_args", nargs=-1, type=click.UNPROCESSED)
def dbt(dbt_args: tuple[str, ...]) -> None:
    """Run any dbt command with the project's directories and target.

    Example: dbt-dlt dbt docs generate. Nothing is written to the audit tables;
    use `transform` for builds that should be traceable.
    """
    from dbt_dlt.dbt_runner import run_dbt

    if not dbt_args:
        raise click.UsageError("Pass a dbt command, for example: dbt-dlt dbt ls")
    sys.exit(run_dbt(load_settings(), list(dbt_args)).returncode)


@main.command()
def sources() -> None:
    """List the registered sources and the raw tables they load."""
    from dbt_dlt.sources import REGISTRY

    for spec in REGISTRY.values():
        click.echo(f"{spec.name}  ({spec.dataset_name})  {spec.description}")
        for table in spec.resources:
            click.echo(f"  {table}")


@main.command()
@click.argument("name")
@click.option("--country", help="ISO 3166-1 alpha-2 country code, for example BE.")
@click.option("--count", default=5, show_default=True, help="Number of candidates to show.")
def geocode(name: str, country: str | None, count: int) -> None:
    """Open-Meteo: find the GeoNames id of a place, to add it to .dlt/config.toml."""
    from dbt_dlt.sources.openmeteo import OpenMeteoError, search_locations

    try:
        candidates = search_locations(name, country, count)
    except OpenMeteoError as exc:
        click.echo(f"FAILED: {exc}", err=True)
        sys.exit(1)
    if not candidates:
        click.echo("No place found.")
        return
    click.echo(
        f"{'id':>9}  {'name':<24} {'country':<8} {'region':<22} {'population':>10}  timezone"
    )
    for place in candidates:
        click.echo(
            f"{place['id']:>9}  {place['name']:<24.24} {place.get('country_code', ''):<8} "
            f"{place.get('admin1') or '':<22.22} {place.get('population') or '':>10}  "
            f"{place.get('timezone', '')}"
        )


@main.command()
@click.option("--limit", default=10, show_default=True, help="Number of runs to show.")
def status(limit: int) -> None:
    """Show the most recent runs from the audit tables."""
    from dlt.destinations.exceptions import DatabaseUndefinedRelation

    from dbt_dlt.destinations import build_pipeline
    from dbt_dlt.runlog import META_PIPELINE_NAME

    settings = load_settings()
    pipeline = build_pipeline(settings, pipeline_name=META_PIPELINE_NAME, dataset_name=META_DATASET)
    try:
        with pipeline.sql_client() as client:
            rows = client.execute_sql(
                "select started_at, finished_at, command, status, run_id, error "
                f"from {client.make_qualified_table_name('pipeline_runs')} order by started_at desc"
            )
    except DatabaseUndefinedRelation:
        click.echo("No runs recorded yet.")
        return
    click.echo(f"{'started (UTC)':<20} {'seconds':>8}  {'command':<10} {'status':<10} run id")
    for started_at, finished_at, command, run_status, run_id, error in rows[:limit]:
        seconds = (
            f"{(finished_at - started_at).total_seconds():.0f}"
            if isinstance(finished_at, datetime)
            else ""
        )
        click.echo(
            f"{started_at:%Y-%m-%d %H:%M:%S}  {seconds:>8}  {command:<10} {run_status:<10} {run_id}"
        )
        if error:
            click.echo(f"{'':<20} {error[:200]}")


def cli() -> None:
    try:
        main()
    except SettingsError as exc:
        click.echo(f"Configuration error: {exc}", err=True)
        sys.exit(2)


if __name__ == "__main__":
    cli()
