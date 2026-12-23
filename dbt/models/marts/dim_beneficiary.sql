with

beneficiaries as (

    select * from {{ ref('stg_kaggle__beneficiaries') }}
    where source_split = 'train'

),

risk_inputs as (

    select
        beneficiary_id,
        chronic_count
    from {{ ref('mart_patient_risk') }}

),

states as (

    select * from {{ ref('ssa_state_codes') }}

)

select
    beneficiaries.beneficiary_id,
    beneficiaries.birth_date,
    beneficiaries.death_date,
    beneficiaries.gender_code,
    beneficiaries.race_code,
    beneficiaries.state_code,
    beneficiaries.county_code,
    beneficiaries.has_renal_disease,
    beneficiaries.has_chronic_alzheimer,
    beneficiaries.has_chronic_heart_failure,
    beneficiaries.has_chronic_kidney_disease,
    beneficiaries.has_chronic_cancer,
    beneficiaries.has_chronic_obstr_pulmonary,
    beneficiaries.has_chronic_depression,
    beneficiaries.has_chronic_diabetes,
    beneficiaries.has_chronic_ischemic_heart,
    beneficiaries.has_chronic_osteoporosis,
    beneficiaries.has_chronic_rheumatoid_arthritis,
    beneficiaries.has_chronic_stroke,
    beneficiaries.part_a_coverage_months,
    beneficiaries.part_b_coverage_months,
    beneficiaries.ip_annual_reimbursement_usd,
    beneficiaries.ip_annual_deductible_usd,
    beneficiaries.op_annual_reimbursement_usd,
    beneficiaries.op_annual_deductible_usd,
    beneficiaries.death_date is not null as is_deceased,
    states.state_name,
    states.state_abbreviation,
    states.region,
    cast(risk_inputs.chronic_count as integer) as chronic_count,
    case
        when risk_inputs.chronic_count = 0 then 'Healthy (0)'
        when risk_inputs.chronic_count <= 2 then 'Low (1-2)'
        when risk_inputs.chronic_count <= 5 then 'Moderate (3-5)'
        when risk_inputs.chronic_count <= 8 then 'High (6-8)'
        else 'Very High (9-11)'
    end as chronic_cohort,
    case
        when risk_inputs.chronic_count = 0 then 1
        when risk_inputs.chronic_count <= 2 then 2
        when risk_inputs.chronic_count <= 5 then 3
        when risk_inputs.chronic_count <= 8 then 4
        else 5
    end as chronic_cohort_order
from beneficiaries
inner join risk_inputs
    on beneficiaries.beneficiary_id = risk_inputs.beneficiary_id
left join states
    on beneficiaries.state_code = states.state_code
