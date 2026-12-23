-- Claims for each sample that needs its own feature matrix, one row per sample and claim.
-- train_h1 and train_h2 are the two halves of 2009; test is the unlabelled Test split.
{% set columns = [
    'claim_id', 'provider_id', 'beneficiary_id', 'claim_start_date',
    'reimbursed_usd', 'attending_physician_id', 'operating_physician_id'
] %}

with

train_halves as (

    select
        case when claim_start_date < date '2009-07-01' then 'train_h1' else 'train_h2' end as sample_name,
        claim_type,
        {{ columns | join(', ') }},
        diagnosis_count
    from {{ ref('fct_claims') }}
    where claim_start_date between date '2009-01-01' and date '2009-12-31'

),

test_inpatient as (

    select
        'test' as sample_name,
        'inpatient' as claim_type,
        {{ columns | join(', ') }},
        {{ filled_diagnosis_count() }} as diagnosis_count
    from {{ ref('stg_kaggle__inpatient_claims') }}
    where dataset_split = 'test'

),

test_outpatient as (

    select
        'test' as sample_name,
        'outpatient' as claim_type,
        {{ columns | join(', ') }},
        {{ filled_diagnosis_count() }} as diagnosis_count
    from {{ ref('stg_kaggle__outpatient_claims') }}
    where dataset_split = 'test'

)

select * from train_halves
union all
select * from test_inpatient
union all
select * from test_outpatient
