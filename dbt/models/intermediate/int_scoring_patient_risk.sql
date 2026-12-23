-- Patient risk score inside each scoring sample, for patients with a claim in that sample.
-- Same inputs and weights as mart_patient_risk; ranks are within the sample.
{% set chronic_flags = [
    'alzheimer', 'heart_failure', 'kidney_disease', 'cancer', 'obstr_pulmonary',
    'depression', 'diabetes', 'ischemic_heart', 'osteoporosis',
    'rheumatoid_arthritis', 'stroke'
] %}

with

claim_activity as (

    select
        sample_name,
        beneficiary_id,
        count(*) as claim_count,
        sum(reimbursed_usd) as total_reimbursed_usd
    from {{ ref('int_scoring_claims') }}
    group by sample_name, beneficiary_id

),

inputs as (

    select
        claim_activity.sample_name,
        claim_activity.beneficiary_id,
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
        claim_activity.claim_count,
        claim_activity.total_reimbursed_usd
    from claim_activity
    inner join {{ ref('stg_kaggle__beneficiaries') }} as beneficiaries
        on claim_activity.beneficiary_id = beneficiaries.beneficiary_id

),

{{ patient_risk_score_ctes(partition_by='sample_name') }}

select
    sample_name,
    beneficiary_id,
    chronic_count,
    risk_score,
    case
        when risk_score <= {{ var('risk_tier_cutoffs').low_max }} then 'Low'
        when risk_score <= {{ var('risk_tier_cutoffs').medium_max }} then 'Medium'
        else 'High'
    end as risk_tier
from scored
