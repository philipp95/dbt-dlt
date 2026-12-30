{{ config(materialized='table') }}

-- Rebuilt in full: a forecast row changes long after it was loaded, on the day
-- the observed weather for its target day arrives. The table stays small (one
-- row per place, issue day and target day), so a rebuild is cheaper than
-- tracking those late changes.
with forecasts as (

    select * from {{ ref('int_weather_forecasts_joined_to_actuals') }}

),

final as (

    select
        location_id,
        forecast_date,
        target_date,
        lead_days,
        forecast_weather_code,
        forecast_temperature_max_c,
        forecast_temperature_min_c,
        forecast_precipitation_mm,
        forecast_precipitation_probability_pct,
        forecast_wind_speed_max_kmh,
        forecast_wind_gusts_max_kmh,
        forecast_sunshine_duration_s,
        forecast_uv_index_max,
        actual_temperature_max_c,
        actual_temperature_min_c,
        actual_precipitation_mm,
        actual_wind_speed_max_kmh,
        temperature_max_error_c,
        temperature_min_error_c,
        precipitation_error_mm,
        wind_speed_max_error_kmh,
        is_verified,
        extracted_at,
        {{ audit_column() }}
    from forecasts

)

select * from final
