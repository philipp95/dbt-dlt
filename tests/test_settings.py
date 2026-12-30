import pytest

from dbt_dlt.destinations import FABRIC_ENV_VARS, build_destination, fabric_credentials
from dbt_dlt.settings import SettingsError, load_settings


def test_the_warehouse_lives_in_the_data_directory_by_default(settings, tmp_path):
    assert settings.destination == "duckdb"
    assert settings.duckdb_path == tmp_path / "data" / "warehouse.duckdb"
    assert settings.pipelines_dir == tmp_path / "data" / "dlt_pipelines"
    assert (settings.dbt_dir / "dbt_project.yml").is_file()


def test_the_warehouse_file_can_be_set_explicitly(settings, tmp_path, monkeypatch):
    monkeypatch.setenv("DBT_DLT_DUCKDB_PATH", str(tmp_path / "elsewhere" / "wh.duckdb"))
    assert load_settings().duckdb_path == tmp_path / "elsewhere" / "wh.duckdb"


def test_an_unsupported_destination_is_refused(settings, monkeypatch):
    monkeypatch.setenv("DBT_DLT_DESTINATION", "snowflake")
    with pytest.raises(SettingsError, match="snowflake"):
        load_settings()


def test_fabric_names_the_variables_it_is_missing(monkeypatch):
    for name in FABRIC_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DBT_FABRIC_HOST", "example.datawarehouse.fabric.microsoft.com")
    with pytest.raises(SettingsError) as error:
        fabric_credentials()
    assert "DBT_FABRIC_HOST" not in str(error.value)
    assert "DBT_FABRIC_DATABASE" in str(error.value)
    assert "DBT_SP_CLIENT_SECRET" in str(error.value)


def test_fabric_destination_is_built_from_the_dbt_profile_variables(settings, monkeypatch):
    pytest.importorskip("dbt.adapters.fabric", reason="needs the fabric extra")
    values = {
        "DBT_FABRIC_HOST": "example.datawarehouse.fabric.microsoft.com",
        "DBT_FABRIC_DATABASE": "WH_weather",
        "DBT_SP_TENANT_ID": "tenant",
        "DBT_SP_CLIENT_ID": "client",
        "DBT_SP_CLIENT_SECRET": "secret",
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("DBT_DLT_DESTINATION", "fabric")

    destination = build_destination(load_settings())

    assert destination.destination_type.endswith("fabric")
    credentials = destination.config_params["credentials"]
    assert credentials["host"] == values["DBT_FABRIC_HOST"]
    assert credentials["database"] == "WH_weather"
    assert credentials["azure_client_id"] == "client"
