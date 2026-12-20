-- Patients bucketed by number of chronic conditions, with claim volume and spend per cohort.
with

cohorts as (

    select
        beneficiary_id,
        chronic_count,
        case
            when chronic_count = 0 then 'Healthy (0)'
            when chronic_count between 1 and 2 then 'Mild (1-2)'
            when chronic_count between 3 and 5 then 'Moderate (3-5)'
            when chronic_count between 6 and 8 then 'High (6-8)'
            else 'Very High (9-11)'
        end as comorbidity_cohort,
        case
            when chronic_count = 0 then 1
            when chronic_count between 1 and 2 then 2
            when chronic_count between 3 and 5 then 3
            when chronic_count between 6 and 8 then 4
            else 5
        end as cohort_order
    from {{ ref('mart_patient_risk') }}

),

patient_costs as (

    select
        beneficiary_id,
        sum(reimbursed_usd) as total_claim_cost,
        count(*) as total_claims
    from {{ ref('fct_claims') }}
    group by beneficiary_id

)

select
    cohorts.comorbidity_cohort,
    count(*) as patient_count,
    round(avg(patient_costs.total_claims), 1) as avg_claims_per_patient,
    round(avg(patient_costs.total_claim_cost), 2) as avg_total_cost_per_patient,
    round(sum(patient_costs.total_claim_cost), 2) as cohort_total_spend
from cohorts
left join patient_costs
    on cohorts.beneficiary_id = patient_costs.beneficiary_id
group by cohorts.comorbidity_cohort, cohorts.cohort_order
order by cohorts.cohort_order asc
