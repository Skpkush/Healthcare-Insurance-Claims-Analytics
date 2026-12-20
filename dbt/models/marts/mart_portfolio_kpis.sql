-- The single definition of the headline portfolio figures. Power BI and the README
-- take these numbers from here; the reconciliation tests pin them.

with

claims as (

    select
        claims.claim_type,
        claims.reimbursed_usd,
        providers.is_flagged
    from {{ ref('fct_claims') }} as claims
    inner join {{ ref('dim_provider') }} as providers
        on claims.provider_id = providers.provider_id

),

claim_totals as (

    select
        count(*) as total_claims,
        count(*) filter (where claim_type = 'inpatient') as inpatient_claims,
        count(*) filter (where claim_type = 'outpatient') as outpatient_claims,
        sum(reimbursed_usd) as total_reimbursed_usd,
        sum(reimbursed_usd) filter (where is_flagged) as flagged_reimbursed_usd
    from claims

),

provider_totals as (

    select
        count(*) as train_providers,
        count(*) filter (where is_flagged) as flagged_providers
    from {{ ref('dim_provider') }}

),

metrics as (

    select
        metric_rows.sort_order,
        metric_rows.metric_name,
        metric_rows.metric_value,
        metric_rows.metric_unit,
        metric_rows.definition
    from claim_totals
    cross join provider_totals
    cross join lateral (
        values
            (
                1, 'total_claims', cast(claim_totals.total_claims as numeric), 'count',
                'Inpatient plus outpatient claims in the train split.'
            ),
            (
                2, 'inpatient_claims', claim_totals.inpatient_claims, 'count',
                'Train-split inpatient claims.'
            ),
            (
                3, 'outpatient_claims', claim_totals.outpatient_claims, 'count',
                'Train-split outpatient claims.'
            ),
            (
                4, 'total_reimbursed_usd', claim_totals.total_reimbursed_usd, 'usd',
                'Sum of InscClaimAmtReimbursed over all train-split claims.'
            ),
            (
                5, 'train_providers', provider_totals.train_providers, 'count',
                'Providers in the labelled train split.'
            ),
            (
                6, 'flagged_providers', provider_totals.flagged_providers, 'count',
                'Train providers labelled PotentialFraud = Yes by the dataset.'
            ),
            (
                7, 'flagged_provider_rate',
                round(cast(provider_totals.flagged_providers as numeric) / provider_totals.train_providers, 4),
                'ratio', 'flagged_providers / train_providers, rounded to 4 decimals.'
            ),
            (
                8, 'flagged_reimbursed_usd', claim_totals.flagged_reimbursed_usd, 'usd',
                'Reimbursed amount on all claims (inpatient and outpatient) billed by flagged providers.'
            ),
            (
                9, 'flagged_reimbursed_share',
                round(claim_totals.flagged_reimbursed_usd / claim_totals.total_reimbursed_usd, 4),
                'ratio', 'flagged_reimbursed_usd / total_reimbursed_usd, rounded to 4 decimals.'
            )
    ) as metric_rows (sort_order, metric_name, metric_value, metric_unit, definition)

)

select
    cast(metric_name as text) as metric_name,
    cast(metric_value as numeric(18, 4)) as metric_value,
    cast(metric_unit as text) as metric_unit,
    cast(definition as text) as definition,
    cast(sort_order as integer) as sort_order
from metrics
