with numbers as (

    {{ number_series() }}

),

hours as (

    select cast(numbers.n as {{ dbt.type_int() }}) as hour_of_day
    from numbers
    where numbers.n < 24

),

known_members as (

    select
        hour_of_day as time_key,
        hour_of_day,
        cast(
            concat(case when hour_of_day < 10 then '0' else '' end, cast(hour_of_day as varchar(2)), ':00')
            as varchar(20)
        ) as hour_label,
        cast(
            case
                when hour_of_day < 6 then 'Night'
                when hour_of_day < 12 then 'Morning'
                when hour_of_day < 18 then 'Afternoon'
                else 'Evening'
            end as varchar(20)
        ) as day_part
    from hours

),

special_members as (

    select
        cast({{ not_applicable_key() }} as {{ dbt.type_int() }}) as time_key,
        cast(null as {{ dbt.type_int() }}) as hour_of_day,
        cast('Not applicable' as varchar(20)) as hour_label,
        cast('Not applicable' as varchar(20)) as day_part

    union all

    select
        cast({{ unknown_key() }} as {{ dbt.type_int() }}) as time_key,
        cast(null as {{ dbt.type_int() }}) as hour_of_day,
        cast('Unknown' as varchar(20)) as hour_label,
        cast('Unknown' as varchar(20)) as day_part

),

final as (

    select
        time_key,
        hour_of_day,
        hour_label,
        day_part
    from special_members

    union all

    select
        time_key,
        hour_of_day,
        hour_label,
        day_part
    from known_members

)

select * from final
