{{ config(unique_key=['location_id', 'observed_at']) }}

with air_quality as (

    select * from {{ ref('stg_openmeteo__air_quality_hourly') }}
    {{ changed_since_last_run('extracted_at') }}

),

ranked as (

    select
        *,
        row_number() over (
            partition by location_id, observed_at
            order by extracted_at desc
        ) as row_recency
    from air_quality

),

final as (

    select
        location_id,
        observed_at,
        pm10_ugm3,
        pm2_5_ugm3,
        carbon_monoxide_ugm3,
        nitrogen_dioxide_ugm3,
        sulphur_dioxide_ugm3,
        ozone_ugm3,
        european_aqi,
        extracted_at,
        cast(observed_at as date) as observation_date,
        {{ hour_of('observed_at') }} as observation_hour,
        {{ audit_column() }}
    from ranked
    where row_recency = 1

)

select * from final
