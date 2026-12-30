"""Runtime settings: where the project lives and which destination it writes to.

Everything is resolved from environment variables so the same code runs on a
laptop, in CI and under systemd. A `.env` file in the project root is loaded if
present; real environment variables win over it.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

DESTINATIONS = ("duckdb", "fabric")

# Names of the datasets (schemas) the framework owns in the destination.
RAW_DATASET_PREFIX = "raw_"
META_DATASET = "meta"


class SettingsError(ValueError):
    """Raised when the environment describes an unusable setup."""


@dataclass(frozen=True)
class Settings:
    project_dir: Path
    data_dir: Path
    duckdb_path: Path
    destination: str
    environment: str

    @property
    def dbt_dir(self) -> Path:
        return self.project_dir / "dbt"

    @property
    def pipelines_dir(self) -> Path:
        """dlt's working directory. Kept next to the data so deleting one resets both."""
        return self.data_dir / "dlt_pipelines"


def find_project_dir() -> Path:
    """Locate the repository root: the folder holding `dbt/dbt_project.yml` and `.dlt/`."""
    explicit = os.environ.get("DBT_DLT_PROJECT_DIR")
    if explicit:
        return Path(explicit).expanduser().resolve()
    candidates = [Path(__file__).resolve().parents[2], Path.cwd(), *Path.cwd().parents]
    for candidate in candidates:
        if (candidate / "dbt" / "dbt_project.yml").is_file():
            return candidate
    raise SettingsError(
        "Cannot find the project: no dbt/dbt_project.yml above the current directory. "
        "Run from the repository or set DBT_DLT_PROJECT_DIR."
    )


def load_settings() -> Settings:
    project_dir = find_project_dir()
    load_dotenv(project_dir / ".env", override=False)

    destination = os.environ.get("DBT_DLT_DESTINATION", "duckdb").strip().lower()
    if destination not in DESTINATIONS:
        raise SettingsError(
            f"DBT_DLT_DESTINATION={destination!r} is not supported; use one of {DESTINATIONS}."
        )

    data_dir = Path(os.environ.get("DBT_DLT_DATA_DIR", project_dir / "data")).expanduser().resolve()
    duckdb_path = (
        Path(os.environ.get("DBT_DLT_DUCKDB_PATH", data_dir / "warehouse.duckdb"))
        .expanduser()
        .resolve()
    )
    data_dir.mkdir(parents=True, exist_ok=True)
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)

    # dlt reads .dlt/config.toml relative to this directory, whatever the cwd is.
    os.environ.setdefault("DLT_PROJECT_DIR", str(project_dir))
    # dbt (profiles.yml) reads the same path, so both tools share one warehouse file.
    os.environ["DBT_DLT_DUCKDB_PATH"] = str(duckdb_path)

    return Settings(
        project_dir=project_dir,
        data_dir=data_dir,
        duckdb_path=duckdb_path,
        destination=destination,
        environment=os.environ.get("DBT_DLT_ENV", "dev").strip().lower(),
    )
