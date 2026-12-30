{#- Every business key of a history-tracked dimension has exactly one current version. -#}
{% test scd2_single_current_version(model, column_name, valid_to='valid_to') %}

select {{ column_name }}
from {{ model }}
group by {{ column_name }}
having sum(case when {{ valid_to }} is null then 1 else 0 end) <> 1

{% endtest %}
