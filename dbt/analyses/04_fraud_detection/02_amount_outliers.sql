-- Claims over $1,000 that are more than 5x the billing provider's median claim.
with

provider_baselines as (

    select
        provider_id,
        percentile_cont(0.5) within group (order by reimbursed_usd) as median_claim
    from {{ ref('fct_claims') }}
    group by provider_id

),

outlier_claims as (

    select
        claims.provider_id,
        claims.claim_id,
        claims.reimbursed_usd,
        provider_baselines.median_claim,
        round(cast(claims.reimbursed_usd / nullif(provider_baselines.median_claim, 0) as numeric), 2)
            as amount_ratio_vs_median
    from {{ ref('fct_claims') }} as claims
    inner join provider_baselines
        on claims.provider_id = provider_baselines.provider_id
    where
        provider_baselines.median_claim > 0
        and claims.reimbursed_usd > 5 * provider_baselines.median_claim
        and claims.reimbursed_usd > 1000

)

select
    outlier_claims.provider_id,
    providers.is_flagged,
    outlier_claims.claim_id,
    round(outlier_claims.reimbursed_usd, 2) as claim_amount,
    round(cast(outlier_claims.median_claim as numeric), 2) as provider_median,
    outlier_claims.amount_ratio_vs_median
from outlier_claims
inner join {{ ref('dim_provider') }} as providers
    on outlier_claims.provider_id = providers.provider_id
order by outlier_claims.amount_ratio_vs_median desc, outlier_claims.claim_id asc
limit 25
