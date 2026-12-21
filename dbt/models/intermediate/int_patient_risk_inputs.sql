-- Raw inputs to the patient risk score, one row per train beneficiary.
{% set chronic_flags = [
    'alzheimer', 'heart_failure', 'kidney_disease', 'cancer', 'obstr_pulmonary',
    'depression', 'diabetes', 'ischemic_heart', 'osteoporosis',
    'rheumatoid_arthritis', 'stroke'
] %}

with

claim_activity as (

    select
        beneficiary_id,
        count(*) as claim_count,
        sum(reimbursed_usd) as total_reimbursed_usd
    from {{ ref('int_claims_unioned') }}
    group by beneficiary_id

)

select
    beneficiaries.beneficiary_id,
    cast(
        extract(year from age(date '{{ var("risk_age_anchor_date") }}', beneficiaries.birth_date))
        as integer
    ) as age_years,
    (
        {%- for flag in chronic_flags %}
            cast(beneficiaries.has_chronic_{{ flag }} as integer){{ " +" if not loop.last }}
        {%- endfor %}
    ) as chronic_count,
    beneficiaries.has_renal_disease,
    coalesce(claim_activity.claim_count, 0) as claim_count,
    coalesce(claim_activity.total_reimbursed_usd, 0) as total_reimbursed_usd
from {{ ref('stg_kaggle__beneficiaries') }} as beneficiaries
left join claim_activity
    on beneficiaries.beneficiary_id = claim_activity.beneficiary_id
where beneficiaries.source_split = 'train'
