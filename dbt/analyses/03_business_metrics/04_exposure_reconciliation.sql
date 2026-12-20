-- Why an inpatient-only provider count does not belong next to the all-claims dollar figure:
-- each row pairs a flagged-provider count with the dollars from the same claim scope.
with

flagged as (

    select
        claims.provider_id,
        claims.reimbursed_usd,
        initcap(claims.claim_type) as claim_scope
    from {{ ref('fct_claims') }} as claims
    inner join {{ ref('dim_provider') }} as providers
        on claims.provider_id = providers.provider_id
    where providers.is_flagged

)

select
    claim_scope,
    count(distinct provider_id) as flagged_providers,
    round(sum(reimbursed_usd), 0) as reimbursed_usd
from flagged
group by claim_scope

union all

select
    'All claims (reported figure)' as claim_scope,
    count(distinct provider_id) as flagged_providers,
    round(sum(reimbursed_usd), 0) as reimbursed_usd
from flagged

order by reimbursed_usd asc
