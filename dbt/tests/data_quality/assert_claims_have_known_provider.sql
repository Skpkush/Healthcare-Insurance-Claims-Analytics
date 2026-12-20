-- Every claim's provider must exist in the labelled provider dimension.
select
    claims.claim_id,
    claims.provider_id
from {{ ref('fct_claims') }} as claims
left join {{ ref('dim_provider') }} as providers on claims.provider_id = providers.provider_id
where providers.provider_id is null
