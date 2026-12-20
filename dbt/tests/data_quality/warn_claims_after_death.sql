{{ config(severity='warn') }}
-- Reported, not blocking: claims that start after the patient's recorded date of death.
select
    claims.claim_id,
    claims.beneficiary_id,
    claims.claim_start_date,
    beneficiaries.death_date
from {{ ref('fct_claims') }} as claims
inner join {{ ref('dim_beneficiary') }} as beneficiaries
    on claims.beneficiary_id = beneficiaries.beneficiary_id
where claims.claim_start_date > beneficiaries.death_date
