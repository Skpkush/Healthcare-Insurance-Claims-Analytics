with

samples as (

    select
        count(*) filter (where sample_name = 'test') as test_providers,
        count(label) filter (where sample_name = 'test') as test_labels,
        sum(total_claims) filter (where sample_name in ('train_h1', 'train_h2')) as claims_2009,
        sum(total_reimbursed) filter (where sample_name in ('train_h1', 'train_h2')) as reimbursed_2009
    from {{ ref('mart_provider_scoring_features') }}

),

expected as (

    select
        count(*) as claims_2009,
        sum(reimbursed_usd) as reimbursed_2009
    from {{ ref('fct_claims') }}
    where claim_start_date between date '2009-01-01' and date '2009-12-31'

)

select samples.*
from samples
cross join expected
where
    samples.test_providers != 1353
    or samples.test_labels != 0
    or samples.claims_2009 != expected.claims_2009
    or samples.reimbursed_2009 != expected.reimbursed_2009
