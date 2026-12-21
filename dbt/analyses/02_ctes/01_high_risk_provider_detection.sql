-- Composite of three percentile-ranked signals (volume, average claim, claims per patient),
-- then the top 5% of that composite. The label is shown as an outcome, not used as an input.
with

provider_volume as (

    select
        provider_id,
        count(*) as total_claims,
        count(distinct beneficiary_id) as unique_patients,
        sum(reimbursed_usd) as total_reimbursed,
        avg(reimbursed_usd) as avg_claim
    from {{ ref('fct_claims') }}
    group by provider_id

),

provider_percentiles as (

    select
        provider_id,
        total_claims,
        unique_patients,
        total_reimbursed,
        avg_claim,
        percent_rank() over (order by total_claims) as pct_volume,
        percent_rank() over (order by avg_claim) as pct_avg_amount,
        percent_rank() over (
            order by cast(total_claims as float) / nullif(unique_patients, 0)
        ) as pct_claims_per_patient
    from provider_volume

),

risk_scored as (

    select
        provider_percentiles.*,
        providers.is_flagged,
        round(cast(
            provider_percentiles.pct_volume * 0.4
            + provider_percentiles.pct_avg_amount * 0.3
            + provider_percentiles.pct_claims_per_patient * 0.3
            as numeric
        ), 4) as composite_risk_score
    from provider_percentiles
    inner join {{ ref('dim_provider') }} as providers
        on provider_percentiles.provider_id = providers.provider_id

),

percentile_filtered as (

    -- The composite is a weighted sum of percentiles, not a percentile, so it is ranked again.
    select
        *,
        percent_rank() over (order by composite_risk_score) as composite_percentile
    from risk_scored

)

select
    provider_id,
    is_flagged,
    total_claims,
    unique_patients,
    round(cast(cast(total_claims as float) / nullif(unique_patients, 0) as numeric), 2) as claims_per_patient,
    round(avg_claim, 2) as avg_claim,
    composite_risk_score,
    round(cast(composite_percentile as numeric), 4) as composite_percentile
from percentile_filtered
where composite_percentile >= 0.95
order by composite_risk_score desc
limit 20
