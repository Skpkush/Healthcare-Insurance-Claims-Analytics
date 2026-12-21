-- Top 15 state codes by billed amount, with the share billed by flagged providers.
with

state_metrics as (

    select
        beneficiaries.state_code,
        count(distinct beneficiaries.beneficiary_id) as patient_count,
        count(*) as claim_count,
        sum(claims.reimbursed_usd) as total_billed,
        sum(claims.reimbursed_usd) filter (where providers.is_flagged) as flagged_billed
    from {{ ref('fct_claims') }} as claims
    inner join {{ ref('dim_beneficiary') }} as beneficiaries
        on claims.beneficiary_id = beneficiaries.beneficiary_id
    inner join {{ ref('dim_provider') }} as providers
        on claims.provider_id = providers.provider_id
    where beneficiaries.state_code is not null
    group by beneficiaries.state_code

)

select
    state_code,
    patient_count,
    claim_count,
    round(total_billed, 2) as total_billed,
    round(coalesce(flagged_billed, 0), 2) as flagged_billed,
    round(100.0 * coalesce(flagged_billed, 0) / nullif(total_billed, 0), 2) as flagged_pct_of_billing
from state_metrics
order by total_billed desc
limit 15
