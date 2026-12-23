-- Port of sql/analysis/05_risk_scoring/01_patient_risk_score_view.sql (mv_patient_risk_score).
-- Each input is scaled to [0, 1] with percent_rank, then weighted. Weights and tier
-- cut-offs live in dbt_project.yml vars (risk_weights, risk_tier_cutoffs).
{% set cut = var('risk_tier_cutoffs') %}

with

inputs as (

    select * from {{ ref('int_patient_risk_inputs') }}

),

{{ patient_risk_score_ctes() }}

select
    beneficiary_id,
    age_years,
    chronic_count,
    has_renal_disease,
    cast(claim_count as bigint) as claim_count,
    cast(total_reimbursed_usd as numeric(14, 2)) as total_reimbursed_usd,
    cast(risk_score as numeric(6, 4)) as risk_score,
    case
        when risk_score <= {{ cut.low_max }} then 'Low'
        when risk_score <= {{ cut.medium_max }} then 'Medium'
        else 'High'
    end as risk_tier
from scored
