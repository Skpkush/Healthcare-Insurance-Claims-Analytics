-- Providers whose busiest day had more than 10 claims.
with

provider_velocity as (

    select
        provider_id,
        max(claim_count) as peak_daily_claims,
        round(avg(claim_count), 2) as avg_daily_claims,
        count(*) as active_days
    from {{ ref('int_provider_daily_volume') }}
    group by provider_id

)

select
    provider_velocity.provider_id,
    providers.is_flagged,
    provider_velocity.peak_daily_claims,
    provider_velocity.avg_daily_claims,
    provider_velocity.active_days
from provider_velocity
inner join {{ ref('dim_provider') }} as providers
    on provider_velocity.provider_id = providers.provider_id
where provider_velocity.peak_daily_claims > 10
order by provider_velocity.peak_daily_claims desc, provider_velocity.provider_id asc
limit 25
