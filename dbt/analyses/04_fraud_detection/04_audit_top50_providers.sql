-- Audit target list: the 50 providers with the most reimbursed dollars, and the running share
-- of all flagged dollars they cover. Ranking uses billing only; the label is an outcome here.
with

provider_billing as (

    select
        providers.provider_id,
        providers.is_flagged,
        count(*) as total_claims,
        sum(claims.reimbursed_usd) as total_reimbursed
    from {{ ref('fct_claims') }} as claims
    inner join {{ ref('dim_provider') }} as providers
        on claims.provider_id = providers.provider_id
    group by providers.provider_id, providers.is_flagged

),

ranked as (

    select
        *,
        row_number() over (order by total_reimbursed desc, provider_id asc) as audit_rank,
        sum(case when is_flagged then total_reimbursed else 0 end) over () as flagged_usd,
        sum(case when is_flagged then total_reimbursed else 0 end)
            over (order by total_reimbursed desc, provider_id asc) as cumulative_flagged_usd
    from provider_billing

)

select
    audit_rank,
    provider_id,
    is_flagged,
    total_claims,
    round(total_reimbursed, 0) as total_reimbursed,
    round(100.0 * cumulative_flagged_usd / flagged_usd, 2) as cumulative_pct_of_flagged_usd
from ranked
where audit_rank <= 50
order by audit_rank asc
