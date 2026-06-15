{% macro financial_year_label(year_col) %}
  /*
    Converts a calendar year integer to Tamil Nadu financial year label.
    e.g. 2022 → '2022-23'
  */
  ({{ year_col }}::text || '-' || lpad((({{ year_col }} + 1) % 100)::text, 2, '0'))
{% endmacro %}


{% macro month_to_fy_order(month_name_col) %}
  /*
    Returns financial year month order (April=1, March=12).
    Used for chronological sorting within a financial year.
  */
  case lower({{ month_name_col }})
    when 'april'     then 1
    when 'may'       then 2
    when 'june'      then 3
    when 'july'      then 4
    when 'august'    then 5
    when 'september' then 6
    when 'october'   then 7
    when 'november'  then 8
    when 'december'  then 9
    when 'january'   then 10
    when 'february'  then 11
    when 'march'     then 12
    else null
  end
{% endmacro %}


{% macro safe_divide(numerator, denominator, default=0) %}
  /*
    Division with zero-denominator guard.
    Usage: {{ safe_divide('total_production', 'total_area') }}
  */
  case
    when ({{ denominator }})::numeric = 0 or {{ denominator }} is null
    then {{ default }}
    else ({{ numerator }})::numeric / ({{ denominator }})::numeric
  end
{% endmacro %}


{% macro rainfall_category(rainfall_col) %}
  /*
    Classify monthly rainfall into IMD standard categories.
    Source: India Meteorological Department classification.
  */
  case
    when {{ rainfall_col }} < 35.5  then 'No Rain / Very Light'
    when {{ rainfall_col }} < 64.5  then 'Light'
    when {{ rainfall_col }} < 115.5 then 'Moderate'
    when {{ rainfall_col }} < 204.5 then 'Rather Heavy'
    when {{ rainfall_col }} < 344.5 then 'Heavy'
    else 'Very Heavy / Extremely Heavy'
  end
{% endmacro %}
