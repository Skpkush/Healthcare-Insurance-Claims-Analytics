-- Headline KPIs. The governed definitions of the core figures live in mart_portfolio_kpis;
-- this query adds averages, medians and distinct counts beside them.
with

claims as (

    select
        claims.provider_id,
        claims.beneficiary_id,
        claims.reimbursed_usd,
        claims.claim_type,
        providers.is_flagged
    from {{ ref('fct_claims') }} as claims
    inner join {{ ref('dim_provider') }} as providers
        on claims.provider_id = providers.provider_id

)

select
    kpis.sort_order,
    kpis.metric_name as metric,
    cast(trim_scale(kpis.metric_value) as text) as metric_value
from {{ ref('mart_portfolio_kpis') }} as kpis

union all

select
    10 as sort_order,
    'avg_claim_usd' as metric,
    cast(round(avg(reimbursed_usd), 2) as text) as metric_value
from claims

union all

select
    11 as sort_order,
    'median_inpatient_claim_usd' as metric,
    cast(percentile_cont(0.5) within group (order by reimbursed_usd) as text) as metric_value
from claims
where claim_type = 'inpatient'

union all

select
    12 as sort_order,
    'median_outpatient_claim_usd' as metric,
    cast(percentile_cont(0.5) within group (order by reimbursed_usd) as text) as metric_value
from claims
where claim_type = 'outpatient'

union all

select
    13 as sort_order,
    'unique_patients_with_claims' as metric,
    cast(count(distinct beneficiary_id) as text) as metric_value
from claims

union all

select
    14 as sort_order,
    'unique_providers_with_claims' as metric,
    cast(count(distinct provider_id) as text) as metric_value
from claims

order by sort_order asc
