with weather_codes as (

    select * from {{ ref('ads_weather_code') }}

),

known_members as (

    select
        {{ surrogate_key_bigint(['weather_code']) }} as weather_code_key,
        weather_code,
        weather_description,
        weather_group,
        is_precipitation,
        dbt_invocation_id
    from weather_codes

),

special_members as (

    select
        cast({{ not_applicable_key() }} as bigint) as weather_code_key,
        cast({{ not_applicable_key() }} as {{ dbt.type_int() }}) as weather_code,
        cast('Not applicable' as varchar(100)) as weather_description,
        cast('Not applicable' as varchar(50)) as weather_group,
        {{ flag('1 = 0') }} as is_precipitation,
        cast(null as varchar(36)) as dbt_invocation_id

    union all

    select
        cast({{ unknown_key() }} as bigint) as weather_code_key,
        cast({{ unknown_key() }} as {{ dbt.type_int() }}) as weather_code,
        cast('Unknown' as varchar(100)) as weather_description,
        cast('Unknown' as varchar(50)) as weather_group,
        {{ flag('1 = 0') }} as is_precipitation,
        cast(null as varchar(36)) as dbt_invocation_id

),

final as (

    select
        weather_code_key,
        weather_code,
        weather_description,
        weather_group,
        is_precipitation,
        dbt_invocation_id
    from special_members

    union all

    select
        weather_code_key,
        weather_code,
        weather_description,
        weather_group,
        is_precipitation,
        dbt_invocation_id
    from known_members

)

select * from final
