{#- The dimension holds both special members: -1 (not applicable) and -2 (unknown). -#}
{% test has_special_members(model, column_name) %}

select expected.member_key
from (
    select {{ dbt_dlt.not_applicable_key() }} as member_key
    union all
    select {{ dbt_dlt.unknown_key() }} as member_key
) as expected
left join {{ model }} as dimension
    on expected.member_key = dimension.{{ column_name }}
where dimension.{{ column_name }} is null

{% endtest %}
