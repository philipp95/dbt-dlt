{#-
    Reconciles a layer with the one before it: the sum of a column must be the
    same in both models. Together with dbt_utils.equal_rowcount this shows that
    no row was lost, duplicated or altered on the way.

    Usage (on a column):
        - equal_control_total:
            arguments:
              compare_model: ref('stg_openmeteo__weather_daily')
-#}
{% test equal_control_total(model, column_name, compare_model, compare_column=none, tolerance=0) %}

with model_side as (

    select coalesce(sum({{ column_name }}), 0) as control_total
    from {{ model }}

),

compare_side as (

    select coalesce(sum({{ compare_column or column_name }}), 0) as control_total
    from {{ compare_model }}

)

select
    model_side.control_total as model_total,
    compare_side.control_total as compare_total
from model_side
cross join compare_side
where abs(model_side.control_total - compare_side.control_total) > {{ tolerance }}

{% endtest %}
