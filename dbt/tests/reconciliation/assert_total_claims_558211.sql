-- 40,474 inpatient + 517,737 outpatient = 558,211.
{% set all_claims = "select count(*) from " ~ ref('fct_claims') %}
{% set inpatient = all_claims ~ " where claim_type = 'inpatient'" %}
{% set outpatient = all_claims ~ " where claim_type = 'outpatient'" %}

select *
from (
    {{ reconcile_metric('total_claims', 558211, all_claims) }}
) as total_check
union all
select *
from (
    {{ reconcile_metric('inpatient_claims', 40474, inpatient) }}
) as inpatient_check
union all
select * from (
    {{ reconcile_metric('outpatient_claims', 517737, outpatient) }}
) as outpatient_check
