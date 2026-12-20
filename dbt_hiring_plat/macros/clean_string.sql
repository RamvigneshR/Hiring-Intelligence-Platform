{%macro clean_string(column_name) %}
    nullif(lower(trim({{ column_name }})), '')
{% endmacro %}