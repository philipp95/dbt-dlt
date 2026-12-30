with seed_data as (

    select * from {{ ref('wmo_weather_codes') }}

),

final as (

    select
        cast(weather_code as {{ dbt.type_int() }}) as weather_code,
        cast(weather_description as varchar(100)) as weather_description,
        cast(weather_group as varchar(50)) as weather_group,
        {{ flag('is_precipitation = 1') }} as is_precipitation
    from seed_data

)

select * from final
