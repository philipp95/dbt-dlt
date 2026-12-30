with source_data as (

    select * from {{ source('openmeteo', 'locations') }}

),

final as (

    select
        cast(location_id as bigint) as location_id,
        cast(name as varchar(200)) as location_name,
        cast(country_code as varchar(2)) as country_code,
        cast(country as varchar(100)) as country_name,
        cast(admin1 as varchar(200)) as region_name,
        cast(admin2 as varchar(200)) as district_name,
        cast(latitude as decimal(9, 6)) as latitude,
        cast(longitude as decimal(9, 6)) as longitude,
        cast(elevation as decimal(7, 1)) as elevation_m,
        cast(timezone as varchar(64)) as timezone_name,
        cast(population as bigint) as population,
        cast(feature_code as varchar(10)) as feature_code,
        {{ as_timestamp('extracted_at') }} as extracted_at
    from source_data

)

select * from final
