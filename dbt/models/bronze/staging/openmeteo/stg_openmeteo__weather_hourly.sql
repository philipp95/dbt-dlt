with source_data as (

    select * from {{ source('openmeteo', 'weather_hourly') }}

),

final as (

    select
        cast(location_id as bigint) as location_id,
        {{ as_timestamp('time') }} as observed_at,
        cast(weather_code as {{ dbt.type_int() }}) as weather_code,
        {{ measure('temperature_2m') }} as temperature_c,
        {{ measure('apparent_temperature') }} as apparent_temperature_c,
        cast(relative_humidity_2m as {{ dbt.type_int() }}) as relative_humidity_pct,
        {{ measure('precipitation') }} as precipitation_mm,
        {{ measure('pressure_msl') }} as pressure_msl_hpa,
        cast(cloud_cover as {{ dbt.type_int() }}) as cloud_cover_pct,
        {{ measure('wind_speed_10m') }} as wind_speed_kmh,
        {{ measure('wind_gusts_10m') }} as wind_gusts_kmh,
        cast(wind_direction_10m as {{ dbt.type_int() }}) as wind_direction_deg,
        {{ as_timestamp('extracted_at') }} as extracted_at
    from source_data

)

select * from final
