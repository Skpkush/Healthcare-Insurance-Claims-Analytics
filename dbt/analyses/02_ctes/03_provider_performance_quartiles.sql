-- Providers split into quartiles by total billed, with the flagged share in each quartile.
with

provider_billing as (

    select
        provider_id,
        count(*) as total_claims,
        count(distinct beneficiary_id) as unique_patients,
        sum(reimbursed_usd) as total_billed
    from {{ ref('fct_claims') }}
    group by provider_id

),

quartiles as (

    select
        provider_id,
        total_claims,
        unique_patients,
        total_billed,
        ntile(4) over (order by total_billed) as billing_quartile
    from provider_billing

)

select
    quartiles.billing_quartile,
    count(*) as provider_count,
    count(*) filter (where providers.is_flagged) as flagged_count,
    round(100.0 * count(*) filter (where providers.is_flagged) / count(*), 2) as flagged_pct,
    round(avg(quartiles.total_billed), 2) as avg_total_billed,
    round(sum(quartiles.total_billed), 2) as quartile_total_billing
from quartiles
inner join {{ ref('dim_provider') }} as providers
    on quartiles.provider_id = providers.provider_id
group by quartiles.billing_quartile
order by quartiles.billing_quartile asc
