{#-
    Every dimension holds two special members, so that a fact foreign key is
    never NULL:

        -1  not applicable   the fact row has no value for this dimension
        -2  unknown          the fact row has a value, but it is not in the dimension

    Use these macros instead of the literals, so the convention lives in one place.
-#}
{% macro not_applicable_key() -%}
    -1
{%- endmacro %}


{% macro unknown_key() -%}
    -2
{%- endmacro %}


{#- Resolve a looked-up dimension key: N/A when the fact has no natural key,
    unknown when the lookup found nothing. -#}
{% macro resolve_key(natural_key, looked_up_key) -%}
    case
        when {{ natural_key }} is null then {{ dbt_dlt.not_applicable_key() }}
        else coalesce({{ looked_up_key }}, {{ dbt_dlt.unknown_key() }})
    end
{%- endmacro %}
