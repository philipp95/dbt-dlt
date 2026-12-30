with weather as (

    select * from {{ ref('ads_weather_daily') }}

),

locations as (

    select * from {{ ref('dim_location') }}

),

weather_codes as (

    select * from {{ ref('dim_weather_code') }}

),

final as (

    select
        {{ surrogate_key_bigint(['weather.location_id', 'weather.observation_date']) }} as weather_daily_key,
        coalesce(locations.location_key, {{ unknown_key() }}) as location_key,
        {{ date_key('weather.observation_date') }} as date_key,
        {{ resolve_key('weather.weather_code', 'weather_codes.weather_code_key') }} as weather_code_key,
        weather.location_id,
        weather.weather_code,
        weather.temperature_max_c,
        weather.temperature_min_c,
        weather.temperature_mean_c,
        weather.temperature_range_c,
        weather.apparent_temperature_max_c,
        weather.apparent_temperature_min_c,
        weather.heating_degree_days,
        weather.sunrise_local_at,
        weather.sunset_local_at,
        weather.daylight_duration_s,
        weather.sunshine_duration_s,
        weather.precipitation_mm,
        weather.rain_mm,
        weather.snowfall_cm,
        weather.precipitation_hours,
        weather.wind_speed_max_kmh,
        weather.wind_gusts_max_kmh,
        weather.wind_direction_dominant_deg,
        weather.is_wet_day,
        weather.is_frost_day,
        weather.dbt_invocation_id
    from weather
    left join locations
        on
            weather.location_id = locations.location_id
            and {{ valid_at('locations', as_timestamp('weather.observation_date')) }}
    left join weather_codes
        on weather.weather_code = weather_codes.weather_code

)

select * from final
