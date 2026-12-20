{{
    config(
        materialized='incremental',
        unique_key='claim_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail',
        indexes=[
            {'columns': ['provider_id', 'claim_start_date']},
            {'columns': ['beneficiary_id', 'claim_start_date']}
        ]
    )
}}

-- The Kaggle data is static, so every run after the first inserts nothing new.
-- The incremental pattern is here to show how a growing claims feed would load:
-- re-read a lookback window and replace rows by claim_id.

with

claims as (

    select * from {{ ref('int_claims_unioned') }}
    {% if is_incremental() %}
        where claim_start_date >= (
                select max(loaded.claim_start_date) - {{ var('fct_claims_lookback_days', 30) }}
                from {{ this }} as loaded
            )
    {% endif %}

),

diagnosis_counts as (

    select
        claim_id,
        count(*) as diagnosis_count
    from {{ ref('int_claim_diagnoses_unpivoted') }}
    group by claim_id

),

procedure_counts as (

    select
        claim_id,
        count(*) as procedure_count
    from {{ ref('int_claim_procedures_unpivoted') }}
    group by claim_id

)

select
    claims.claim_id,
    claims.claim_type,
    claims.provider_id,
    claims.beneficiary_id,
    claims.claim_start_date,
    claims.claim_end_date,
    claims.admission_date,
    claims.discharge_date,
    claims.claim_end_date - claims.claim_start_date as claim_duration_days,
    claims.reimbursed_usd,
    claims.deductible_paid_usd,
    claims.attending_physician_id,
    claims.operating_physician_id,
    claims.other_physician_id,
    claims.admit_diagnosis_code,
    claims.diagnosis_group_code,
    cast(coalesce(diagnosis_counts.diagnosis_count, 0) as integer) as diagnosis_count,
    cast(coalesce(procedure_counts.procedure_count, 0) as integer) as procedure_count
from claims
left join diagnosis_counts on claims.claim_id = diagnosis_counts.claim_id
left join procedure_counts on claims.claim_id = procedure_counts.claim_id
