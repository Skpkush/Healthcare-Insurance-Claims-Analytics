-- Provider ranking by reimbursed dollars: top 10 within flagged and within non-flagged providers.
with

provider_metrics as (

    select
        providers.provider_id,
        providers.is_flagged,
        count(*) as total_claims,
        sum(claims.reimbursed_usd) as total_reimbursed,
        avg(claims.reimbursed_usd) as avg_claim_amount
    from {{ ref('fct_claims') }} as claims
    inner join {{ ref('dim_provider') }} as providers
        on claims.provider_id = providers.provider_id
    group by providers.provider_id, providers.is_flagged

),

ranked_metrics as (

    select
        provider_id,
        is_flagged,
        total_claims,
        round(total_reimbursed, 2) as total_reimbursed,
        round(avg_claim_amount, 2) as avg_claim_amount,
        rank() over (
            partition by is_flagged
            order by total_reimbursed desc
        ) as rank_within_flag_status,
        cast(percent_rank() over (
            partition by is_flagged
            order by total_reimbursed
        ) as numeric(5, 4)) as percentile_within_status
    from provider_metrics

)

select
    provider_id,
    is_flagged,
    total_claims,
    total_reimbursed,
    avg_claim_amount,
    rank_within_flag_status,
    percentile_within_status
from ranked_metrics
where rank_within_flag_status <= 10
order by is_flagged desc, rank_within_flag_status asc
