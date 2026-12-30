{{ config(unique_key=['location_id', 'observation_date']) }}

with weather as (

    select * from {{ ref('stg_openmeteo__weather_daily') }}
    {{ changed_since_last_run('extracted_at') }}

),

-- Keep the latest version of each day; recent days are revised by the source.
ranked as (

    select
        *,
        row_number() over (
            partition by location_id, observation_date
            order by extracted_at desc
        ) as row_recency
    from weather

),

final as (

    select
        location_id,
        observation_date,
        weather_code,
        temperature_max_c,
        temperature_min_c,
        temperature_mean_c,
        apparent_temperature_max_c,
        apparent_temperature_min_c,
        sunrise_local_at,
        sunset_local_at,
        daylight_duration_s,
        sunshine_duration_s,
        precipitation_mm,
        rain_mm,
        snowfall_cm,
        precipitation_hours,
        wind_speed_max_kmh,
        wind_gusts_max_kmh,
        wind_direction_dominant_deg,
        extracted_at,
        {{ measure('temperature_max_c - temperature_min_c') }} as temperature_range_c,
        {{ measure(
            'case when temperature_mean_c < ' ~ var('heating_degree_base_c')
            ~ ' then ' ~ var('heating_degree_base_c') ~ ' - temperature_mean_c else 0 end'
        ) }} as heating_degree_days,
        {{ flag('precipitation_mm >= ' ~ var('wet_day_threshold_mm')) }} as is_wet_day,
        {{ flag('temperature_min_c < 0') }} as is_frost_day,
        {{ audit_column() }}
    from ranked
    where row_recency = 1

)

select * from final
