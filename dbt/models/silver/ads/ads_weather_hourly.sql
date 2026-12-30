{{ config(unique_key=['location_id', 'observed_at']) }}

with weather as (

    select * from {{ ref('stg_openmeteo__weather_hourly') }}
    {{ changed_since_last_run('extracted_at') }}

),

ranked as (

    select
        *,
        row_number() over (
            partition by location_id, observed_at
            order by extracted_at desc
        ) as row_recency
    from weather

),

final as (

    select
        location_id,
        observed_at,
        weather_code,
        temperature_c,
        apparent_temperature_c,
        relative_humidity_pct,
        precipitation_mm,
        pressure_msl_hpa,
        cloud_cover_pct,
        wind_speed_kmh,
        wind_gusts_kmh,
        wind_direction_deg,
        extracted_at,
        cast(observed_at as date) as observation_date,
        {{ hour_of('observed_at') }} as observation_hour,
        {{ audit_column() }}
    from ranked
    where row_recency = 1

)

select * from final
