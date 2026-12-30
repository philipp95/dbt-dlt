"""dbt-dlt: dlt ingestion and dbt transformation in one framework."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("dbt-dlt")
except PackageNotFoundError:  # running from a checkout that was never installed
    __version__ = "0.0.0"
