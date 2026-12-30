#!/usr/bin/env bash
# Install or update the scheduled run on this machine, as the current user.
#
#   deploy/systemd/install.sh [--ref <branch, tag or commit>] [--no-enable]
#
# What it does:
#   1. clones the repository into a separate deployment folder (never the
#      folder you develop in) and checks out the requested ref
#   2. creates the virtual environment from the lock file, installs the dbt packages
#   3. writes an environment file (kept if it already exists)
#   4. installs the systemd user units and enables the daily timer
#
# Run it again to deploy a newer version: it fetches, checks out and re-syncs.
# Requirements: git, uv, and a user session that may linger
# (`loginctl enable-linger $USER`) so the timer runs while nobody is logged in.
set -euo pipefail

REF="main"
ENABLE=1
while [[ $# -gt 0 ]]; do
    case "$1" in
        --ref) REF="$2"; shift 2 ;;
        --no-enable) ENABLE=0; shift ;;
        -h|--help) sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "Unknown argument: $1" >&2; exit 2 ;;
    esac
done

REPO_URL="${DBT_DLT_REPO_URL:-https://github.com/philipp95/dbt-dlt.git}"
APP_DIR="${DBT_DLT_APP_DIR:-$HOME/services/dbt-dlt}"
DATA_DIR="${DBT_DLT_DATA_DIR:-$HOME/data/dbt-dlt}"
ENV_FILE="${DBT_DLT_ENV_FILE:-$HOME/.config/dbt-dlt/env}"
UNIT_DIR="$HOME/.config/systemd/user"
SOURCE_DIR="$(cd "$(dirname "$0")" && pwd)"

command -v uv >/dev/null || { echo "uv is not installed: https://docs.astral.sh/uv/" >&2; exit 1; }

echo "==> Code: $APP_DIR at $REF"
if [[ ! -d "$APP_DIR/.git" ]]; then
    mkdir -p "$(dirname "$APP_DIR")"
    git clone --quiet "$REPO_URL" "$APP_DIR"
fi
git -C "$APP_DIR" fetch --quiet --tags origin
git -C "$APP_DIR" checkout --quiet "$REF"
# A branch follows its remote; a tag or commit stays where it is.
if git -C "$APP_DIR" symbolic-ref -q HEAD >/dev/null; then
    git -C "$APP_DIR" merge --quiet --ff-only "origin/$REF"
fi
echo "    $(git -C "$APP_DIR" log -1 --format='%h %s')"

echo "==> Environment"
(cd "$APP_DIR" && uv sync --locked --no-dev --quiet)
mkdir -p "$DATA_DIR" "$(dirname "$ENV_FILE")"
if [[ ! -f "$ENV_FILE" ]]; then
    cat > "$ENV_FILE" <<ENV
# Environment of the scheduled dbt-dlt run. See .env.example for all options.
DBT_DLT_ENV=prod
DBT_DLT_DESTINATION=duckdb
DBT_DLT_PROJECT_DIR=$APP_DIR
DBT_DLT_DATA_DIR=$DATA_DIR
ENV
    chmod 600 "$ENV_FILE"
    echo "    wrote $ENV_FILE"
else
    echo "    kept $ENV_FILE"
fi
(set -a; . "$ENV_FILE"; set +a; cd "$APP_DIR" && .venv/bin/dbt-dlt dbt deps >/dev/null)

echo "==> systemd user units"
mkdir -p "$UNIT_DIR"
sed -e "s|@APP_DIR@|$APP_DIR|g" -e "s|@ENV_FILE@|$ENV_FILE|g" \
    "$SOURCE_DIR/dbt-dlt.service" > "$UNIT_DIR/dbt-dlt.service"
cp "$SOURCE_DIR/dbt-dlt.timer" "$UNIT_DIR/dbt-dlt.timer"
systemctl --user daemon-reload
if [[ "$ENABLE" -eq 1 ]]; then
    systemctl --user enable --now dbt-dlt.timer
    systemctl --user list-timers dbt-dlt.timer --no-pager
else
    echo "    units installed, timer not enabled (--no-enable)"
fi

cat <<DONE

Done.
  Run now:        systemctl --user start dbt-dlt.service
  Follow the log: journalctl --user -u dbt-dlt.service -f
  Run history:    (set -a; . $ENV_FILE; set +a; $APP_DIR/.venv/bin/dbt-dlt status)
DONE
