with source_data as (

    select * from {{ source('openmeteo', 'weather_forecast_daily') }}

),

final as (

    select
        cast(location_id as bigint) as location_id,
        cast(forecast_date as date) as forecast_date,
        cast(date as date) as target_date,
        cast(weather_code as {{ dbt.type_int() }}) as weather_code,
        {{ measure('temperature_2m_max') }} as temperature_max_c,
        {{ measure('temperature_2m_min') }} as temperature_min_c,
        {{ measure('precipitation_sum') }} as precipitation_mm,
        cast(precipitation_probability_max as {{ dbt.type_int() }}) as precipitation_probability_max_pct,
        {{ measure('wind_speed_10m_max') }} as wind_speed_max_kmh,
        {{ measure('wind_gusts_10m_max') }} as wind_gusts_max_kmh,
        cast(wind_direction_10m_dominant as {{ dbt.type_int() }}) as wind_direction_dominant_deg,
        {{ measure('sunshine_duration') }} as sunshine_duration_s,
        {{ measure('uv_index_max') }} as uv_index_max,
        {{ as_timestamp('extracted_at') }} as extracted_at
    from source_data

)

select * from final
