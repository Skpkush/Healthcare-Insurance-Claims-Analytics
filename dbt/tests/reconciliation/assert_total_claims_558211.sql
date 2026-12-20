-- 40,474 inpatient + 517,737 outpatient = 558,211.
select * from (
    {{ reconcile_metric('total_claims', 558211, "select count(*) from " ~ ref('fct_claims')) }}
) as total_check
union all
select * from (
    {{ reconcile_metric('inpatient_claims', 40474, "select count(*) from " ~ ref('fct_claims') ~ " where claim_type = 'inpatient'") }}
) as inpatient_check
union all
select * from (
    {{ reconcile_metric('outpatient_claims', 517737, "select count(*) from " ~ ref('fct_claims') ~ " where claim_type = 'outpatient'") }}
) as outpatient_check
