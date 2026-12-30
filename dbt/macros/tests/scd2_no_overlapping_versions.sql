{#- No two versions of one business key are valid at the same moment.
    Validity is half-open: valid_from is inclusive, valid_to exclusive. -#}
{% test scd2_no_overlapping_versions(model, column_name, valid_from='valid_from', valid_to='valid_to') %}

select
    earlier.{{ column_name }},
    earlier.{{ valid_from }} as earlier_valid_from,
    later.{{ valid_from }} as later_valid_from
from {{ model }} as earlier
inner join {{ model }} as later
    on
        earlier.{{ column_name }} = later.{{ column_name }}
        and earlier.{{ valid_from }} < later.{{ valid_from }}
        and (earlier.{{ valid_to }} is null or earlier.{{ valid_to }} > later.{{ valid_from }})

{% endtest %}
