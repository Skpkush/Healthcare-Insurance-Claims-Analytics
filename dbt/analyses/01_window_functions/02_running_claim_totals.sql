-- Running claim totals and a 7-row rolling average for the three highest-volume providers.
with

top_3_providers as (

    select provider_id
    from {{ ref('fct_claims') }}
    group by provider_id
    order by count(*) desc, provider_id asc
    limit 3

),

daily_provider_claims as (

    select
        claims.provider_id,
        claims.claim_start_date as claim_date,
        count(*) as claims_today,
        sum(claims.reimbursed_usd) as dollars_today
    from {{ ref('fct_claims') }} as claims
    inner join top_3_providers
        on claims.provider_id = top_3_providers.provider_id
    group by claims.provider_id, claims.claim_start_date

)

select
    provider_id,
    claim_date,
    claims_today,
    sum(claims_today) over (
        partition by provider_id
        order by claim_date
        rows unbounded preceding
    ) as running_claim_count,
    round(dollars_today, 2) as dollars_today,
    round(sum(dollars_today) over (
        partition by provider_id
        order by claim_date
        rows unbounded preceding
    ), 2) as running_dollars,
    round(avg(claims_today) over (
        partition by provider_id
        order by claim_date
        rows between 6 preceding and current row
    ), 2) as rolling_7day_avg_claims
from daily_provider_claims
order by provider_id asc, claim_date asc
limit 50
