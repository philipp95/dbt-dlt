-- History-tracked (type 2) dimension. One row per place and version.
--
--   versioned attributes  latitude, longitude, elevation_m, timezone_name, population
--                         taken from the version in ads_location_snapshot
--   overwritten attributes  names, country, region, district, feature code, is_active
--                         taken from ads_location, so every version shows today's value
with versions as (

    select * from {{ ref('ads_location_snapshot') }}

),

current_locations as (

    select * from {{ ref('ads_location') }}

),

numbered as (

    select
        location_id,
        latitude,
        longitude,
        elevation_m,
        timezone_name,
        population,
        dbt_valid_from,
        dbt_valid_to,
        dbt_invocation_id,
        row_number() over (
            partition by location_id
            order by dbt_valid_from
        ) as version_number
    from versions

),

-- The first version is valid from the floor, not from the day it was loaded,
-- so facts older than the first load still find their place.
conformed as (

    select
        location_id,
        latitude,
        longitude,
        elevation_m,
        timezone_name,
        population,
        dbt_invocation_id,
        case
            when version_number = 1 then {{ validity_floor() }}
            else {{ as_timestamp('dbt_valid_from') }}
        end as valid_from,
        {{ as_timestamp('dbt_valid_to') }} as valid_to,
        {{ flag('dbt_valid_to is null') }} as is_current
    from numbered

),

known_members as (

    select
        {{ surrogate_key_bigint(['conformed.location_id', 'conformed.valid_from']) }} as location_key,
        conformed.location_id,
        current_locations.location_name,
        current_locations.country_code,
        current_locations.country_name,
        current_locations.region_name,
        current_locations.district_name,
        current_locations.feature_code,
        conformed.latitude,
        conformed.longitude,
        conformed.elevation_m,
        conformed.timezone_name,
        conformed.population,
        current_locations.is_active,
        conformed.valid_from,
        conformed.valid_to,
        conformed.is_current,
        conformed.dbt_invocation_id
    from conformed
    inner join current_locations
        on conformed.location_id = current_locations.location_id

),

special_members as (

    select
        cast({{ not_applicable_key() }} as bigint) as location_key,
        cast({{ not_applicable_key() }} as bigint) as location_id,
        cast('Not applicable' as varchar(200)) as location_name,
        cast(null as varchar(2)) as country_code,
        cast('Not applicable' as varchar(100)) as country_name,
        cast('Not applicable' as varchar(200)) as region_name,
        cast('Not applicable' as varchar(200)) as district_name,
        cast(null as varchar(10)) as feature_code,
        cast(null as decimal(9, 6)) as latitude,
        cast(null as decimal(9, 6)) as longitude,
        cast(null as decimal(7, 1)) as elevation_m,
        cast(null as varchar(64)) as timezone_name,
        cast(null as bigint) as population,
        {{ flag('1 = 0') }} as is_active,
        {{ validity_floor() }} as valid_from,
        cast(null as {{ dbt.type_timestamp() }}) as valid_to,
        {{ flag('1 = 1') }} as is_current,
        cast(null as varchar(36)) as dbt_invocation_id

    union all

    select
        cast({{ unknown_key() }} as bigint) as location_key,
        cast({{ unknown_key() }} as bigint) as location_id,
        cast('Unknown' as varchar(200)) as location_name,
        cast(null as varchar(2)) as country_code,
        cast('Unknown' as varchar(100)) as country_name,
        cast('Unknown' as varchar(200)) as region_name,
        cast('Unknown' as varchar(200)) as district_name,
        cast(null as varchar(10)) as feature_code,
        cast(null as decimal(9, 6)) as latitude,
        cast(null as decimal(9, 6)) as longitude,
        cast(null as decimal(7, 1)) as elevation_m,
        cast(null as varchar(64)) as timezone_name,
        cast(null as bigint) as population,
        {{ flag('1 = 0') }} as is_active,
        {{ validity_floor() }} as valid_from,
        cast(null as {{ dbt.type_timestamp() }}) as valid_to,
        {{ flag('1 = 1') }} as is_current,
        cast(null as varchar(36)) as dbt_invocation_id

),

final as (

    select
        location_key,
        location_id,
        location_name,
        country_code,
        country_name,
        region_name,
        district_name,
        feature_code,
        latitude,
        longitude,
        elevation_m,
        timezone_name,
        population,
        is_active,
        valid_from,
        valid_to,
        is_current,
        dbt_invocation_id
    from special_members

    union all

    select
        location_key,
        location_id,
        location_name,
        country_code,
        country_name,
        region_name,
        district_name,
        feature_code,
        latitude,
        longitude,
        elevation_m,
        timezone_name,
        population,
        is_active,
        valid_from,
        valid_to,
        is_current,
        dbt_invocation_id
    from known_members

)

select * from final
