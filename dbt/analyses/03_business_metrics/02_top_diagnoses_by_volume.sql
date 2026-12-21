-- Top 20 diagnosis codes by claim appearances, with the share billed by flagged providers.
select
    diagnoses.diagnosis_code,
    dim_diagnosis.description,
    count(*) as claim_appearances,
    count(distinct diagnoses.claim_id) as unique_claims,
    count(*) filter (where providers.is_flagged) as appearances_on_flagged_provider_claims,
    round(100.0 * count(*) filter (where providers.is_flagged) / count(*), 2) as flagged_concentration_pct
from {{ ref('bridge_claim_diagnosis') }} as diagnoses
inner join {{ ref('fct_claims') }} as claims
    on diagnoses.claim_id = claims.claim_id
inner join {{ ref('dim_provider') }} as providers
    on claims.provider_id = providers.provider_id
left join {{ ref('dim_diagnosis') }} as dim_diagnosis
    on diagnoses.diagnosis_code = dim_diagnosis.diagnosis_code
group by diagnoses.diagnosis_code, dim_diagnosis.description
order by claim_appearances desc, diagnoses.diagnosis_code asc
limit 20
