{#-
    Deterministic, case-insensitive BIGINT surrogate key.

    Hashes the natural key once with SHA-256 and keeps the first 7 bytes, so the
    value is a non-negative 64-bit integer: the key type every dimension and
    fact in gold uses. The same input gives the same key on every run and in
    every environment of one engine.

    Normalisation rules. Changing any of them changes every key and means
    rebuilding every model that stores one:

      - each field is cast to text and upper-cased, so 'abc' and 'ABC' are one key
      - fields are joined with '-' so ('ab', 'c') cannot collide with ('a', 'bc')
      - NULL becomes a sentinel so (NULL, 'a') cannot collide with ('', 'a')

    Usage:
        {{ surrogate_key_bigint(['location_id', 'observation_date']) }} as weather_daily_key
-#}
{% macro surrogate_key_bigint(field_list) -%}
    {{ return(adapter.dispatch('surrogate_key_bigint', 'dbt_dlt')(field_list)) }}
{%- endmacro %}


{% macro surrogate_key_input(field_list, text_type) -%}
    {%- set parts = [] -%}
    {%- for field in field_list -%}
        {%- do parts.append(
            "coalesce(upper(cast(" ~ field ~ " as " ~ text_type ~ ")), '_surrogate_key_null_')"
        ) -%}
        {%- if not loop.last -%}
            {%- do parts.append("'-'") -%}
        {%- endif -%}
    {%- endfor -%}
    {#- T-SQL concat() needs at least two arguments. -#}
    {{- parts[0] if parts | length < 2 else 'concat(' ~ parts | join(', ') ~ ')' -}}
{%- endmacro %}


{#- DuckDB: sha256() returns hex text; 14 hex digits are 7 bytes. -#}
{% macro default__surrogate_key_bigint(field_list) -%}
    cast(('0x' || substr(sha256({{ dbt_dlt.surrogate_key_input(field_list, 'varchar') }}), 1, 14)) as bigint)
{%- endmacro %}


{#- Fabric: hashbytes() returns binary; a zero byte in front keeps the value positive. -#}
{% macro fabric__surrogate_key_bigint(field_list) -%}
    convert(
        bigint,
        0x00 + substring(
            hashbytes('SHA2_256', {{ dbt_dlt.surrogate_key_input(field_list, 'varchar(8000)') }}),
            1,
            7
        )
    )
{%- endmacro %}
