with forecasts as (

    select * from {{ ref('stg_openmeteo__weather_forecast_daily') }}

),

actuals as (

    select * from {{ ref('stg_openmeteo__weather_daily') }}

),

-- A forecast is verified once the observed weather for its target day has been loaded.
final as (

    select
        forecasts.location_id,
        forecasts.forecast_date,
        forecasts.target_date,
        forecasts.weather_code as forecast_weather_code,
        forecasts.temperature_max_c as forecast_temperature_max_c,
        forecasts.temperature_min_c as forecast_temperature_min_c,
        forecasts.precipitation_mm as forecast_precipitation_mm,
        forecasts.precipitation_probability_max_pct as forecast_precipitation_probability_pct,
        forecasts.wind_speed_max_kmh as forecast_wind_speed_max_kmh,
        forecasts.wind_gusts_max_kmh as forecast_wind_gusts_max_kmh,
        forecasts.sunshine_duration_s as forecast_sunshine_duration_s,
        forecasts.uv_index_max as forecast_uv_index_max,
        actuals.temperature_max_c as actual_temperature_max_c,
        actuals.temperature_min_c as actual_temperature_min_c,
        actuals.precipitation_mm as actual_precipitation_mm,
        actuals.wind_speed_max_kmh as actual_wind_speed_max_kmh,
        forecasts.extracted_at,
        cast(
            {{ dbt.datediff('forecasts.forecast_date', 'forecasts.target_date', 'day') }}
            as {{ dbt.type_int() }}
        ) as lead_days,
        {{ measure('forecasts.temperature_max_c - actuals.temperature_max_c') }} as temperature_max_error_c,
        {{ measure('forecasts.temperature_min_c - actuals.temperature_min_c') }} as temperature_min_error_c,
        {{ measure('forecasts.precipitation_mm - actuals.precipitation_mm') }} as precipitation_error_mm,
        {{ measure('forecasts.wind_speed_max_kmh - actuals.wind_speed_max_kmh') }} as wind_speed_max_error_kmh,
        {{ flag('actuals.location_id is not null') }} as is_verified
    from forecasts
    left join actuals
        on
            forecasts.location_id = actuals.location_id
            and forecasts.target_date = actuals.observation_date

)

select * from final
