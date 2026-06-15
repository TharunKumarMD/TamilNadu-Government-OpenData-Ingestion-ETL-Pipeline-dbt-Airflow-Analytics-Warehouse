{% test rainfall_within_range(model, column_name, min_val=0, max_val=3000) %}
/*
  Custom test: flags rainfall values outside the physically plausible range.
  Tamil Nadu max monthly rainfall: ~2500mm (extreme events).
  Values above max_val indicate data entry errors.
*/

select
    district_name,
    year,
    month,
    {{ column_name }} as rainfall_mm
from {{ model }}
where
    {{ column_name }} < {{ min_val }}
    or {{ column_name }} > {{ max_val }}

{% endtest %}
