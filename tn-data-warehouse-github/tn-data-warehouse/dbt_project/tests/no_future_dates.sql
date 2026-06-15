{% test no_future_dates(model, column_name) %}
/*
  Custom test: fails if any date in column_name is in the future.
  Catches common data quality issues with source timestamps.
*/

select
    {{ column_name }},
    count(*) as row_count
from {{ model }}
where {{ column_name }} > current_date
group by {{ column_name }}

{% endtest %}
