{#- Raw CSVs encode missing values as 'NA' or an empty string. Both become null. -#}
{% macro clean_text(column) -%}
    nullif(nullif(trim({{ column }}), ''), 'NA')
{%- endmacro %}

{#- Medical codes: null-clean, then strip a trailing '.0' left by float formatting. -#}
{% macro clean_code(column) -%}
    regexp_replace({{ clean_text(column) }}, '\.0$', '')
{%- endmacro %}
