{#-
    History tracking (slowly changing dimension type 2) in one place.

    A versioned dimension has valid_from (inclusive), valid_to (exclusive, NULL
    for the current version) and is_current. The first version of a business
    key is valid from the floor below rather than from the day it was loaded:
    otherwise every fact dated before go-live would miss the dimension.
-#}
{% macro validity_floor() -%}
    cast('1900-01-01' as {{ dbt.type_timestamp() }})
{%- endmacro %}


{#-
    The condition that picks the dimension version valid at a point in time.
    Never join a versioned dimension on is_current: that would assign every
    historical fact to today's version.

    Usage:
        left join locations
            on weather.location_id = locations.location_id
            and {{ valid_at('locations', as_timestamp('weather.observation_date')) }}
-#}
{% macro valid_at(dimension, event_at) -%}
    {{ event_at }} >= {{ dimension }}.valid_from
    and ({{ dimension }}.valid_to is null or {{ event_at }} < {{ dimension }}.valid_to)
{%- endmacro %}
