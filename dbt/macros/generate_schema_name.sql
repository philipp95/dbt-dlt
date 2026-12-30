{#-
    Schema naming: a model lands in exactly the schema its folder configures
    (bronze_<source>, silver, gold), without the target schema as a prefix.

    Environments are separated by warehouse, not by schema prefix: every DuckDB
    file and every Fabric warehouse holds one environment.
-#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
