{%- set start_date = var('dim_date_start') -%}
{%- set end_date = (run_started_at.year + var('dim_date_years_ahead')) ~ '-12-31' -%}
{%- set to_date = modules.datetime.date.fromisoformat -%}
{%- set day_count = (to_date(end_date) - to_date(start_date)).days + 1 -%}
{%- if day_count > 10000 -%}
    {{ exceptions.raise_compiler_error(
        "dim_date spans " ~ day_count ~ " days; number_series() yields 10000. Move dim_date_start forward."
    ) }}
{%- endif -%}

with numbers as (

    {{ number_series() }}

),

calendar as (

    select
        cast(
            {{ dbt.dateadd('day', 'numbers.n', "cast('" ~ start_date ~ "' as date)") }}
            as date
        ) as calendar_date
    from numbers
    where numbers.n < {{ day_count }}

),

-- 1900-01-01 was a Monday, so the day number modulo 7 gives the ISO weekday
-- without relying on engine or session settings.
numbered as (

    select
        calendar_date,
        {{ dbt.datediff("cast('1900-01-01' as date)", 'calendar_date', 'day') }} as day_number -- noqa: LT05
    from calendar

),

enriched as (

    select
        calendar_date,
        year(calendar_date) as year_number,
        month(calendar_date) as month_number,
        day(calendar_date) as day_of_month,
        day_number % 7 + 1 as day_of_week
    from numbered

),

known_members as (

    select
        {{ date_key('calendar_date') }} as date_key,
        calendar_date,
        cast(year_number as {{ dbt.type_int() }}) as year_number,
        cast(floor((month_number + 2) / 3.0) as {{ dbt.type_int() }}) as quarter_number,
        cast(month_number as {{ dbt.type_int() }}) as month_number,
        cast(
            case month_number
                when 1 then 'January'
                when 2 then 'February'
                when 3 then 'March'
                when 4 then 'April'
                when 5 then 'May'
                when 6 then 'June'
                when 7 then 'July'
                when 8 then 'August'
                when 9 then 'September'
                when 10 then 'October'
                when 11 then 'November'
                else 'December'
            end as varchar(20)
        ) as month_name,
        cast(year_number * 100 + month_number as {{ dbt.type_int() }}) as year_month_number,
        cast(day_of_month as {{ dbt.type_int() }}) as day_of_month,
        cast(day_of_week as {{ dbt.type_int() }}) as day_of_week,
        cast(
            case day_of_week
                when 1 then 'Monday'
                when 2 then 'Tuesday'
                when 3 then 'Wednesday'
                when 4 then 'Thursday'
                when 5 then 'Friday'
                when 6 then 'Saturday'
                else 'Sunday'
            end as varchar(20)
        ) as day_name,
        {{ flag('day_of_week >= 6') }} as is_weekend
    from enriched

),

special_members as (

    select
        cast({{ not_applicable_key() }} as {{ dbt.type_int() }}) as date_key,
        cast(null as date) as calendar_date,
        cast(null as {{ dbt.type_int() }}) as year_number,
        cast(null as {{ dbt.type_int() }}) as quarter_number,
        cast(null as {{ dbt.type_int() }}) as month_number,
        cast('Not applicable' as varchar(20)) as month_name,
        cast(null as {{ dbt.type_int() }}) as year_month_number,
        cast(null as {{ dbt.type_int() }}) as day_of_month,
        cast(null as {{ dbt.type_int() }}) as day_of_week,
        cast('Not applicable' as varchar(20)) as day_name,
        {{ flag('1 = 0') }} as is_weekend

    union all

    select
        cast({{ unknown_key() }} as {{ dbt.type_int() }}) as date_key,
        cast(null as date) as calendar_date,
        cast(null as {{ dbt.type_int() }}) as year_number,
        cast(null as {{ dbt.type_int() }}) as quarter_number,
        cast(null as {{ dbt.type_int() }}) as month_number,
        cast('Unknown' as varchar(20)) as month_name,
        cast(null as {{ dbt.type_int() }}) as year_month_number,
        cast(null as {{ dbt.type_int() }}) as day_of_month,
        cast(null as {{ dbt.type_int() }}) as day_of_week,
        cast('Unknown' as varchar(20)) as day_name,
        {{ flag('1 = 0') }} as is_weekend

),

final as (

    select
        date_key,
        calendar_date,
        year_number,
        quarter_number,
        month_number,
        month_name,
        year_month_number,
        day_of_month,
        day_of_week,
        day_name,
        is_weekend
    from special_members

    union all

    select
        date_key,
        calendar_date,
        year_number,
        quarter_number,
        month_number,
        month_name,
        year_month_number,
        day_of_month,
        day_of_week,
        day_name,
        is_weekend
    from known_members

)

select * from final
