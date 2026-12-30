with source_data as (

    select * from {{ source('openmeteo', 'air_quality_hourly') }}

),

final as (

    select
        cast(location_id as bigint) as location_id,
        {{ as_timestamp('time') }} as observed_at,
        {{ measure('pm10') }} as pm10_ugm3,
        {{ measure('pm2_5') }} as pm2_5_ugm3,
        {{ measure('carbon_monoxide') }} as carbon_monoxide_ugm3,
        {{ measure('nitrogen_dioxide') }} as nitrogen_dioxide_ugm3,
        {{ measure('sulphur_dioxide') }} as sulphur_dioxide_ugm3,
        {{ measure('ozone') }} as ozone_ugm3,
        cast(european_aqi as {{ dbt.type_int() }}) as european_aqi,
        {{ as_timestamp('extracted_at') }} as extracted_at
    from source_data

)

select * from final
