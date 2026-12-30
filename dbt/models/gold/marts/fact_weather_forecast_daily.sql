with forecasts as (

    select * from {{ ref('ads_weather_forecast_daily') }}

),

locations as (

    select * from {{ ref('dim_location') }}

),

weather_codes as (

    select * from {{ ref('dim_weather_code') }}

),

-- dim_date plays two roles here: the day the forecast was issued and the day
-- it is for. The place is the version that was valid when the forecast was issued.
final as (

    select
        {{ surrogate_key_bigint([
            'forecasts.location_id', 'forecasts.forecast_date', 'forecasts.target_date'
        ]) }} as weather_forecast_daily_key,
        coalesce(locations.location_key, {{ unknown_key() }}) as location_key,
        {{ date_key('forecasts.forecast_date') }} as forecast_date_key,
        {{ date_key('forecasts.target_date') }} as target_date_key,
        {{ resolve_key('forecasts.forecast_weather_code', 'weather_codes.weather_code_key') }}
            as forecast_weather_code_key,
        forecasts.location_id,
        forecasts.forecast_weather_code,
        forecasts.lead_days,
        forecasts.is_verified,
        forecasts.forecast_temperature_max_c,
        forecasts.forecast_temperature_min_c,
        forecasts.forecast_precipitation_mm,
        forecasts.forecast_precipitation_probability_pct,
        forecasts.forecast_wind_speed_max_kmh,
        forecasts.forecast_wind_gusts_max_kmh,
        forecasts.forecast_sunshine_duration_s,
        forecasts.forecast_uv_index_max,
        forecasts.actual_temperature_max_c,
        forecasts.actual_temperature_min_c,
        forecasts.actual_precipitation_mm,
        forecasts.actual_wind_speed_max_kmh,
        forecasts.temperature_max_error_c,
        forecasts.temperature_min_error_c,
        forecasts.precipitation_error_mm,
        forecasts.wind_speed_max_error_kmh,
        forecasts.dbt_invocation_id
    from forecasts
    left join locations
        on
            forecasts.location_id = locations.location_id
            and {{ valid_at('locations', as_timestamp('forecasts.forecast_date')) }}
    left join weather_codes
        on forecasts.forecast_weather_code = weather_codes.weather_code

)

select * from final
