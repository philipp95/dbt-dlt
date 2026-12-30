from click.testing import CliRunner

from dbt_dlt.cli import main


def invoke(*args):
    return CliRunner().invoke(main, list(args))


def test_help_lists_the_commands():
    result = invoke("--help")
    assert result.exit_code == 0
    for command in ("run", "ingest", "transform", "dbt", "geocode", "status"):
        assert command in result.output


def test_an_unknown_resource_is_refused_before_anything_runs():
    result = invoke("ingest", "--resource", "weather_weekly")
    assert result.exit_code == 2
    assert "Unknown resource(s) ['weather_weekly']" in result.output


def test_select_and_selector_exclude_each_other():
    result = invoke("transform", "--select", "dim_date", "--selector", "gold_star_schema")
    assert result.exit_code == 2
    assert "either --select or --selector" in result.output


def test_a_date_must_be_iso_formatted():
    result = invoke("ingest", "--start-date", "01/06/2026")
    assert result.exit_code == 2
    assert "YYYY-MM-DD" in result.output


def test_status_on_a_new_warehouse(settings):
    result = invoke("status")
    assert result.exit_code == 0
    assert "No runs recorded yet." in result.output
