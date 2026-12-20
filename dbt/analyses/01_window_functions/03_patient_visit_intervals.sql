-- Patients with 3+ claims from 3+ distinct providers inside any 7-day window.
-- Postgres has no count(distinct) over (...), so provider IDs are collected with
-- array_agg over a RANGE time window and counted distinct after a cheap prefilter.
with

windowed as (

    select
        beneficiary_id,
        claim_start_date as visit_date,
        count(*) over visit_window as visits_in_7day_window,
        array_agg(provider_id) over visit_window as providers_in_window
    from {{ ref('fct_claims') }}
    window visit_window as (
        partition by beneficiary_id
        order by claim_start_date
        range between interval '6 days' preceding and current row
    )

),

prefiltered as (

    select
        beneficiary_id,
        visit_date,
        visits_in_7day_window,
        (
            select count(distinct window_providers.provider_id)
            from unnest(windowed.providers_in_window) as window_providers (provider_id)
        ) as distinct_providers_in_7day_window
    from windowed
    where visits_in_7day_window >= 3

)

select
    beneficiary_id,
    visit_date,
    visits_in_7day_window,
    distinct_providers_in_7day_window
from prefiltered
where distinct_providers_in_7day_window >= 3
order by distinct_providers_in_7day_window desc, beneficiary_id asc, visit_date asc
limit 50
