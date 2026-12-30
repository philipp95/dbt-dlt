{#-
    The one audit column a row carries: the id of the dbt invocation that wrote it.

    It is stamped where a row is first materialised (the ADS models) and passed
    through unchanged by gold. Everything else about that run - when it ran,
    its status, row counts, the dlt load behind it - is found by joining to the
    audit tables in the meta schema:

        select *
        from gold.fact_weather_daily as fact
        inner join meta.dbt_invocations as invocation
            on fact.dbt_invocation_id = invocation.invocation_id

    Usage (last item of a final CTE's select list):
        {{ audit_column() }}
-#}
{% macro audit_column() -%}
    cast('{{ invocation_id }}' as varchar(36)) as dbt_invocation_id
{%- endmacro %}
