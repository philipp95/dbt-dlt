{% docs actual_precipitation_mm %}
Observed total precipitation of the target day, in millimetres; null until verified.
{% enddocs %}

{% docs actual_temperature_max_c %}
Observed highest air temperature of the target day, in degrees Celsius; null until verified.
{% enddocs %}

{% docs actual_temperature_min_c %}
Observed lowest air temperature of the target day, in degrees Celsius; null until verified.
{% enddocs %}

{% docs actual_wind_speed_max_kmh %}
Observed highest wind speed of the target day, in kilometres per hour; null until verified.
{% enddocs %}

{% docs apparent_temperature_c %}
Apparent (feels-like) temperature, in degrees Celsius.
{% enddocs %}

{% docs apparent_temperature_max_c %}
Highest apparent (feels-like) temperature of the day, in degrees Celsius.
{% enddocs %}

{% docs apparent_temperature_min_c %}
Lowest apparent (feels-like) temperature of the day, in degrees Celsius.
{% enddocs %}

{% docs carbon_monoxide_ugm3 %}
Carbon monoxide concentration, in micrograms per cubic metre.
{% enddocs %}

{% docs cloud_cover_pct %}
Share of the sky covered by clouds, in percent (0 to 100).
{% enddocs %}

{% docs country_code %}
ISO 3166-1 alpha-2 code of the country.
{% enddocs %}

{% docs country_name %}
Name of the country.
{% enddocs %}

{% docs daylight_duration_s %}
Time between sunrise and sunset, in seconds.
{% enddocs %}

{% docs dbt_invocation_id %}
Id of the dbt invocation that last wrote the row; joins to meta.dbt_invocations.invocation_id.
{% enddocs %}

{% docs dbt_invocation_id_dim %}
Id of the dbt invocation that last wrote the row; joins to meta.dbt_invocations.invocation_id. Null
on the special members.
{% enddocs %}

{% docs district_name %}
Name of the second-level administrative area (district or county).
{% enddocs %}

{% docs dlt_load_id %}
Id of the dlt load that wrote the row; joins to raw_openmeteo._dlt_loads.
{% enddocs %}

{% docs elevation_m %}
Elevation of the place above sea level, in metres.
{% enddocs %}

{% docs european_aqi %}
European Air Quality Index of the hour; higher is worse, 0 is the best value.
{% enddocs %}

{% docs extracted_at %}
UTC time the dlt load that fetched the row started; the same for all rows of one load.
{% enddocs %}

{% docs feature_code %}
GeoNames feature code of the place, for example PPL for a populated place.
{% enddocs %}

{% docs forecast_date %}
Local calendar day on which the forecast was issued.
{% enddocs %}

{% docs forecast_precipitation_mm %}
Forecast total precipitation of the target day, in millimetres.
{% enddocs %}

{% docs forecast_precipitation_probability_pct %}
Forecast highest probability of precipitation on the target day, in percent.
{% enddocs %}

{% docs forecast_sunshine_duration_s %}
Forecast time with direct sunshine on the target day, in seconds.
{% enddocs %}

{% docs forecast_temperature_max_c %}
Forecast highest air temperature of the target day, in degrees Celsius.
{% enddocs %}

{% docs forecast_temperature_min_c %}
Forecast lowest air temperature of the target day, in degrees Celsius.
{% enddocs %}

{% docs forecast_uv_index_max %}
Forecast highest UV index of the target day.
{% enddocs %}

{% docs forecast_weather_code %}
Forecast WMO weather interpretation code for the target day; joins to ads_weather_code.
{% enddocs %}

{% docs forecast_wind_gusts_max_kmh %}
Forecast highest wind gust of the target day, in kilometres per hour.
{% enddocs %}

{% docs forecast_wind_speed_max_kmh %}
Forecast highest wind speed of the target day, in kilometres per hour.
{% enddocs %}

{% docs heating_degree_days %}
Degrees Celsius the daily mean temperature is below the heating base temperature; 0 when it is at or
above it.
{% enddocs %}

{% docs is_frost_day %}
True when the lowest temperature of the day is below 0 degrees Celsius.
{% enddocs %}

{% docs is_precipitation %}
True when the weather code stands for any kind of precipitation.
{% enddocs %}

{% docs is_verified %}
True once the observed weather for the target day is loaded; the actual and error columns are null
before.
{% enddocs %}

{% docs is_wet_day %}
True when the precipitation of the day reaches the wet day threshold (variable
wet_day_threshold_mm).
{% enddocs %}

{% docs latitude %}
Latitude of the place in decimal degrees, positive north.
{% enddocs %}

{% docs lead_days %}
Number of days between forecast_date and target_date (0 to 15).
{% enddocs %}

{% docs location_id %}
GeoNames id of the place.
{% enddocs %}

{% docs location_name %}
Name of the place.
{% enddocs %}

{% docs longitude %}
Longitude of the place in decimal degrees, positive east.
{% enddocs %}

{% docs nitrogen_dioxide_ugm3 %}
Nitrogen dioxide concentration, in micrograms per cubic metre.
{% enddocs %}

{% docs observation_date %}
Local calendar day of the place that the observation is for.
{% enddocs %}

{% docs observation_date_utc %}
UTC calendar date of observed_at.
{% enddocs %}

{% docs observation_hour %}
UTC hour of the day (0 to 23) of observed_at; the key into dim_time.
{% enddocs %}

{% docs observed_at %}
Start of the observed hour, in UTC, stored without time zone.
{% enddocs %}

{% docs ozone_ugm3 %}
Ozone concentration, in micrograms per cubic metre.
{% enddocs %}

{% docs pm10_ugm3 %}
Particulate matter of 10 micrometres or smaller, in micrograms per cubic metre.
{% enddocs %}

{% docs pm2_5_ugm3 %}
Particulate matter of 2.5 micrometres or smaller, in micrograms per cubic metre.
{% enddocs %}

{% docs population %}
Number of inhabitants of the place.
{% enddocs %}

{% docs precipitation_error_mm %}
Forecast minus observed precipitation, in millimetres; null until verified.
{% enddocs %}

{% docs precipitation_hours %}
Number of hours of the day with precipitation.
{% enddocs %}

{% docs precipitation_mm_day %}
Total precipitation of the day (rain, showers and snow melt water), in millimetres.
{% enddocs %}

{% docs precipitation_mm_hour %}
Total precipitation of the hour, in millimetres.
{% enddocs %}

{% docs pressure_msl_hpa %}
Air pressure reduced to mean sea level, in hectopascals.
{% enddocs %}

{% docs rain_mm %}
Rain of the day, excluding showers and snow, in millimetres.
{% enddocs %}

{% docs region_name %}
Name of the first-level administrative region (state or province).
{% enddocs %}

{% docs relative_humidity_pct %}
Relative humidity at 2 m height, in percent (0 to 100).
{% enddocs %}

{% docs snowfall_cm %}
Snowfall of the day, in centimetres.
{% enddocs %}

{% docs sulphur_dioxide_ugm3 %}
Sulphur dioxide concentration, in micrograms per cubic metre.
{% enddocs %}

{% docs sunrise_local_at %}
Time of sunrise on the local wall clock of the place.
{% enddocs %}

{% docs sunset_local_at %}
Time of sunset on the local wall clock of the place.
{% enddocs %}

{% docs sunshine_duration_s %}
Time with direct sunshine during the day, in seconds.
{% enddocs %}

{% docs target_date %}
Local calendar day the forecast is for.
{% enddocs %}

{% docs temperature_c %}
Air temperature at 2 m height, in degrees Celsius.
{% enddocs %}

{% docs temperature_max_c %}
Highest air temperature of the day at 2 m height, in degrees Celsius.
{% enddocs %}

{% docs temperature_max_error_c %}
Forecast minus observed highest temperature, in degrees Celsius; null until verified.
{% enddocs %}

{% docs temperature_mean_c %}
Mean air temperature of the day at 2 m height, in degrees Celsius.
{% enddocs %}

{% docs temperature_min_c %}
Lowest air temperature of the day at 2 m height, in degrees Celsius.
{% enddocs %}

{% docs temperature_min_error_c %}
Forecast minus observed lowest temperature, in degrees Celsius; null until verified.
{% enddocs %}

{% docs temperature_range_c %}
Difference between the highest and lowest air temperature of the day, in degrees Celsius.
{% enddocs %}

{% docs timezone_name %}
IANA time zone name of the place, for example Europe/Brussels.
{% enddocs %}

{% docs weather_code %}
WMO weather interpretation code for the day or hour; joins to ads_weather_code.
{% enddocs %}

{% docs weather_description %}
Plain-English description of the WMO weather code.
{% enddocs %}

{% docs weather_group %}
Broad group the WMO weather code belongs to, for example Rain or Snow.
{% enddocs %}

{% docs wind_direction_deg %}
Wind direction at 10 m height, in degrees (0 to 360, 0 is north).
{% enddocs %}

{% docs wind_direction_dominant_deg %}
Dominant wind direction of the day at 10 m height, in degrees (0 to 360, 0 is north).
{% enddocs %}

{% docs wind_gusts_kmh %}
Wind gust at 10 m height, in kilometres per hour.
{% enddocs %}

{% docs wind_gusts_max_kmh %}
Highest wind gust of the day at 10 m height, in kilometres per hour.
{% enddocs %}

{% docs wind_speed_kmh %}
Wind speed at 10 m height, in kilometres per hour.
{% enddocs %}

{% docs wind_speed_max_error_kmh %}
Forecast minus observed highest wind speed, in kilometres per hour; null until verified.
{% enddocs %}

{% docs wind_speed_max_kmh %}
Highest wind speed of the day at 10 m height, in kilometres per hour.
{% enddocs %}
