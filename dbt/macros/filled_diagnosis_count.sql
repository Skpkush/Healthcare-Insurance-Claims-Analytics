{#- How many of the ten diagnosis positions on a claim are filled. -#}
{% macro filled_diagnosis_count() -%}
num_nonnulls({% for i in range(1, 11) %}diagnosis_code_{{ i }}{{ ', ' if not loop.last }}{% endfor %})
{%- endmacro %}
