with source_data as (

    select * from {{ source('openmeteo', 'weather_daily') }}

),

final as (

    select
        cast(location_id as bigint) as location_id,
        cast(date as date) as observation_date,
        cast(weather_code as {{ dbt.type_int() }}) as weather_code,
        {{ measure('temperature_2m_max') }} as temperature_max_c,
        {{ measure('temperature_2m_min') }} as temperature_min_c,
        {{ measure('temperature_2m_mean') }} as temperature_mean_c,
        {{ measure('apparent_temperature_max') }} as apparent_temperature_max_c,
        {{ measure('apparent_temperature_min') }} as apparent_temperature_min_c,
        {{ as_timestamp('sunrise') }} as sunrise_local_at,
        {{ as_timestamp('sunset') }} as sunset_local_at,
        {{ measure('daylight_duration') }} as daylight_duration_s,
        {{ measure('sunshine_duration') }} as sunshine_duration_s,
        {{ measure('precipitation_sum') }} as precipitation_mm,
        {{ measure('rain_sum') }} as rain_mm,
        {{ measure('snowfall_sum') }} as snowfall_cm,
        {{ measure('precipitation_hours') }} as precipitation_hours,
        {{ measure('wind_speed_10m_max') }} as wind_speed_max_kmh,
        {{ measure('wind_gusts_10m_max') }} as wind_gusts_max_kmh,
        cast(wind_direction_10m_dominant as {{ dbt.type_int() }}) as wind_direction_dominant_deg,
        {{ as_timestamp('extracted_at') }} as extracted_at
    from source_data

)

select * from final
