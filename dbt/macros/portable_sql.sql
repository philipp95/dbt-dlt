{#-
    Small helpers that keep the models free of engine-specific SQL, so the same
    project runs on DuckDB and on Fabric Warehouse.
-#}

{#- A 0/1 flag as the engine's boolean type (boolean on DuckDB, bit on Fabric).
    T-SQL has no true/false literals, hence the case expression. -#}
{% macro flag(condition) -%}
    cast(case when {{ condition }} then 1 else 0 end as {{ dbt.type_boolean() }})
{%- endmacro %}


{#- All measures share one exact numeric type, so sums reconcile to the cent. -#}
{% macro measure(expression) -%}
    cast({{ expression }} as decimal(18, 4))
{%- endmacro %}


{% macro as_timestamp(expression) -%}
    cast({{ expression }} as {{ dbt.type_timestamp() }})
{%- endmacro %}


{#- The date as an integer YYYYMMDD: the key of dim_date. -#}
{% macro date_key(date_expression) -%}
    cast(
        year({{ date_expression }}) * 10000
        + month({{ date_expression }}) * 100
        + day({{ date_expression }})
        as {{ dbt.type_int() }}
    )
{%- endmacro %}


{% macro hour_of(timestamp_expression) -%}
    {{ return(adapter.dispatch('hour_of', 'dbt_dlt')(timestamp_expression)) }}
{%- endmacro %}

{% macro default__hour_of(timestamp_expression) -%}
    cast(extract(hour from {{ timestamp_expression }}) as {{ dbt.type_int() }})
{%- endmacro %}

{% macro fabric__hour_of(timestamp_expression) -%}
    cast(datepart(hour, {{ timestamp_expression }}) as {{ dbt.type_int() }})
{%- endmacro %}


{#- The integers 0 to 9999 in a column n, without engine-specific generators. -#}
{% macro number_series() -%}
    select ones.digit + tens.digit * 10 + hundreds.digit * 100 + thousands.digit * 1000 as n
    from ({{ dbt_dlt.digits() }}) as ones
    cross join ({{ dbt_dlt.digits() }}) as tens
    cross join ({{ dbt_dlt.digits() }}) as hundreds
    cross join ({{ dbt_dlt.digits() }}) as thousands
{%- endmacro %}

{% macro digits() -%}
    {%- for digit in range(10) -%}
        select {{ digit }} as digit{% if not loop.last %} union all {% endif %}
    {%- endfor -%}
{%- endmacro %}
