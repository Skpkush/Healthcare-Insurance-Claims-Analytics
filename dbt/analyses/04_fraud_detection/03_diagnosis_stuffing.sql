-- Distribution of filled diagnosis positions per claim, flagged vs non-flagged providers.
-- Claims with no diagnosis codes are excluded, as in the original query.
select
    providers.is_flagged,
    claims.diagnosis_count,
    count(*) as claim_count,
    round(100.0 * count(*) / sum(count(*)) over (partition by providers.is_flagged), 2) as pct_of_flag_status
from {{ ref('fct_claims') }} as claims
inner join {{ ref('dim_provider') }} as providers
    on claims.provider_id = providers.provider_id
where claims.diagnosis_count > 0
group by providers.is_flagged, claims.diagnosis_count
order by providers.is_flagged desc, claims.diagnosis_count asc
