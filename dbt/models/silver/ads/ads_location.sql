{{ config(materialized='table') }}

with locations as (

    select * from {{ ref('stg_openmeteo__locations') }}

),

latest_load as (

    select max(extracted_at) as extracted_at from locations

),

-- A place that is no longer configured stops being refreshed. It is kept and
-- flagged inactive, so the facts already loaded for it keep their dimension.
final as (

    select
        locations.location_id,
        locations.location_name,
        locations.country_code,
        locations.country_name,
        locations.region_name,
        locations.district_name,
        locations.latitude,
        locations.longitude,
        locations.elevation_m,
        locations.timezone_name,
        locations.population,
        locations.feature_code,
        locations.extracted_at,
        {{ flag('locations.extracted_at = latest_load.extracted_at') }} as is_active,
        {{ audit_column() }}
    from locations
    cross join latest_load

)

select * from final
