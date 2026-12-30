with weather as (

    select * from {{ ref('ads_weather_hourly') }}

),

locations as (

    select * from {{ ref('dim_location') }}

),

weather_codes as (

    select * from {{ ref('dim_weather_code') }}

),

final as (

    select
        {{ surrogate_key_bigint(['weather.location_id', 'weather.observed_at']) }} as weather_hourly_key,
        coalesce(locations.location_key, {{ unknown_key() }}) as location_key,
        {{ date_key('weather.observation_date') }} as date_key,
        weather.observation_hour as time_key,
        {{ resolve_key('weather.weather_code', 'weather_codes.weather_code_key') }} as weather_code_key,
        weather.location_id,
        weather.weather_code,
        weather.observed_at,
        weather.temperature_c,
        weather.apparent_temperature_c,
        weather.relative_humidity_pct,
        weather.precipitation_mm,
        weather.pressure_msl_hpa,
        weather.cloud_cover_pct,
        weather.wind_speed_kmh,
        weather.wind_gusts_kmh,
        weather.wind_direction_deg,
        weather.dbt_invocation_id
    from weather
    left join locations
        on
            weather.location_id = locations.location_id
            and {{ valid_at('locations', 'weather.observed_at') }}
    left join weather_codes
        on weather.weather_code = weather_codes.weather_code

)

select * from final
