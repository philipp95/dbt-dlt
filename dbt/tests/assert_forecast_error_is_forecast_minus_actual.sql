-- A forecast row that has its observation must carry an error equal to forecast
-- minus actual, and a row without one must carry no error.
select
    weather_forecast_daily_key,
    forecast_temperature_max_c,
    actual_temperature_max_c,
    temperature_max_error_c
from {{ ref('fact_weather_forecast_daily') }}
where
    (
        actual_temperature_max_c is not null
        and temperature_max_error_c <> forecast_temperature_max_c - actual_temperature_max_c
    )
    or (actual_temperature_max_c is null and temperature_max_error_c is not null)
