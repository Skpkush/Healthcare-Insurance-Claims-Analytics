{#-
  Used by tests/reconciliation/*.sql. Returns one row per check that does not equal the
  expected figure: the KPI row in mart_portfolio_kpis and an independent recomputation.
  A missing KPI row also fails. Never edit the expected value to make a test pass.
-#}
{% macro reconcile_metric(metric_name, expected, recompute_sql) %}
with

checks as (

    select 'mart_portfolio_kpis' as checked_in, max(metric_value) as actual_value
    from {{ ref('mart_portfolio_kpis') }}
    where metric_name = '{{ metric_name }}'

    union all

    select 'recomputed' as checked_in, cast(({{ recompute_sql }}) as numeric) as actual_value

)

select
    '{{ metric_name }}' as metric_name,
    checked_in,
    actual_value,
    {{ expected }} as expected_value
from checks
where actual_value is null or actual_value <> {{ expected }}
{% endmacro %}
