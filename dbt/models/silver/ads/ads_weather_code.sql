{{ config(materialized='table') }}

with weather_codes as (

    select * from {{ ref('stg_reference__wmo_weather_codes') }}

),

final as (

    select
        weather_code,
        weather_description,
        weather_group,
        is_precipitation,
        {{ audit_column() }}
    from weather_codes

)

select * from final
