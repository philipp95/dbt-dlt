with air_quality as (

    select * from {{ ref('ads_air_quality_hourly') }}

),

locations as (

    select * from {{ ref('dim_location') }}

),

final as (

    select
        {{ surrogate_key_bigint(['air_quality.location_id', 'air_quality.observed_at']) }} as air_quality_hourly_key,
        coalesce(locations.location_key, {{ unknown_key() }}) as location_key,
        {{ date_key('air_quality.observation_date') }} as date_key,
        air_quality.observation_hour as time_key,
        air_quality.location_id,
        air_quality.observed_at,
        air_quality.pm10_ugm3,
        air_quality.pm2_5_ugm3,
        air_quality.carbon_monoxide_ugm3,
        air_quality.nitrogen_dioxide_ugm3,
        air_quality.sulphur_dioxide_ugm3,
        air_quality.ozone_ugm3,
        air_quality.european_aqi,
        air_quality.dbt_invocation_id
    from air_quality
    left join locations
        on
            air_quality.location_id = locations.location_id
            and {{ valid_at('locations', 'air_quality.observed_at') }}

)

select * from final
