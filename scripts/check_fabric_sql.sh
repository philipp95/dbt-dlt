#!/usr/bin/env bash
# Static check of the Fabric Warehouse target, without a warehouse.
#
#   1. parse the project with the dbt-fabric adapter
#   2. compile every model and test to T-SQL (no connection is opened)
#   3. parse the compiled SQL with sqlfluff's T-SQL grammar
#
# It catches SQL that only DuckDB understands before it reaches a Fabric
# workspace. It does not replace a real run: nothing is executed.
#
# Needs the optional dependencies:  uv sync --extra fabric
set -euo pipefail

cd "$(dirname "$0")/../dbt"

# Placeholders: the profile needs values to render, nothing connects to them.
export DBT_FABRIC_HOST="${DBT_FABRIC_HOST:-static-check.datawarehouse.fabric.microsoft.com}"
export DBT_FABRIC_DATABASE="${DBT_FABRIC_DATABASE:-static_check}"
export DBT_SP_TENANT_ID="${DBT_SP_TENANT_ID:-static-check}"
export DBT_SP_CLIENT_ID="${DBT_SP_CLIENT_ID:-static-check}"
export DBT_SP_CLIENT_SECRET="${DBT_SP_CLIENT_SECRET:-static-check}"

target_path="target/fabric"
rm -rf "$target_path"

dbt compile \
    --target fabric \
    --project-dir . \
    --profiles-dir . \
    --target-path "$target_path" \
    --no-introspect \
    --no-populate-cache \
    --vars '{assume_incremental: true}'

compiled="$target_path/compiled/dbt_dlt"
count=$(find "$compiled" -name '*.sql' | wc -l)
echo "Parsing $count compiled files as T-SQL..."
if ! sqlfluff parse --dialect tsql --templater raw "$compiled" > "$target_path/tsql_parse.log" 2>&1; then
    grep -B2 -A12 -i "parsing violations" "$target_path/tsql_parse.log" || tail -40 "$target_path/tsql_parse.log"
    echo "The compiled SQL is not valid T-SQL. Full output: dbt/$target_path/tsql_parse.log" >&2
    exit 1
fi
echo "OK: $count files compile for Fabric and parse as T-SQL."
