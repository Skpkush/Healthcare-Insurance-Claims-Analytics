-- Port of ml/features/01_provider_features.sql (mv_provider_features).
-- Column names, order, types and rounding are kept identical so the saved v1 models
-- (ml/models/*.joblib) can score this table directly. Do not rename columns here.

with

claims as (

    select * from {{ ref('fct_claims') }}

),

provider_volume as (

    select
        provider_id,
        count(*) as total_claims,
        count(distinct beneficiary_id) as unique_patients,
        count(distinct claim_start_date) as active_days,
        count(*) filter (where claim_type = 'inpatient') as inpatient_claims,
        count(*) filter (where claim_type = 'outpatient') as outpatient_claims
    from claims
    group by provider_id

),

provider_amounts as (

    select
        provider_id,
        sum(reimbursed_usd) as total_reimbursed,
        avg(reimbursed_usd) as avg_claim_amount,
        stddev(reimbursed_usd) as stddev_claim_amount,
        percentile_cont(0.5) within group (order by reimbursed_usd) as median_claim,
        max(reimbursed_usd) as max_claim_amount
    from claims
    group by provider_id

),

provider_velocity as (

    select
        provider_id,
        max(claim_count) as peak_daily_claims,
        avg(claim_count) as avg_daily_claims
    from {{ ref('int_provider_daily_volume') }}
    group by provider_id

),

provider_diagnoses as (

    -- Claims with no diagnosis rows count as null, as in the original LEFT JOIN.
    select
        provider_id,
        cast(avg(nullif(diagnosis_count, 0)) as numeric(5, 2)) as avg_diagnoses_per_claim,
        max(nullif(diagnosis_count, 0)) as max_diagnoses_per_claim,
        count(*) filter (where diagnosis_count >= 9) as claims_with_9plus_diagnoses
    from claims
    group by provider_id

),

provider_patient_risk as (

    -- Claim-weighted: a patient with many claims counts once per claim.
    select
        claims.provider_id,
        avg(patient_risk_scores.risk_score) as avg_patient_risk_score,
        cast(count(*) filter (where patient_risk_scores.risk_tier = 'High') as float)
        / nullif(count(*), 0) as pct_high_risk_patients,
        avg(patient_risk_scores.chronic_count) as avg_patient_chronic_count
    from claims
    inner join {{ ref('mart_patient_risk') }} as patient_risk_scores
        on claims.beneficiary_id = patient_risk_scores.beneficiary_id
    group by claims.provider_id

),

provider_physicians as (

    select
        provider_id,
        count(distinct attending_physician_id) as distinct_attending_physicians,
        count(distinct operating_physician_id) as distinct_operating_physicians
    from claims
    group by provider_id

),

billing_cutoffs as (

    -- One row: the billing quartile boundaries over all train providers.
    select
        percentile_cont(0.25) within group (order by total_reimbursed) as p25,
        percentile_cont(0.50) within group (order by total_reimbursed) as p50,
        percentile_cont(0.75) within group (order by total_reimbursed) as p75
    from provider_amounts

),

model_scores as (

    select * from {{ ref('provider_lr_oof_scores') }}

),

signals as (

    -- The dataset label is deliberately not an input to anything here.
    select
        amounts.provider_id,
        model_scores.lr_oof_score,
        model_scores.lr_oof_score >= {{ var('risk_flag_score_threshold') }} as is_model_hit,
        velocity.peak_daily_claims > {{ var('risk_flag_peak_daily_claims') }} as is_velocity_outlier,
        case
            when amounts.total_reimbursed <= billing_cutoffs.p25 then 'Q1 (Lowest)'
            when amounts.total_reimbursed <= billing_cutoffs.p50 then 'Q2'
            when amounts.total_reimbursed <= billing_cutoffs.p75 then 'Q3'
            else 'Q4 (Highest)'
        end as billing_quartile
    from provider_amounts as amounts
    cross join billing_cutoffs
    left join model_scores on amounts.provider_id = model_scores.provider_id
    left join provider_velocity as velocity on amounts.provider_id = velocity.provider_id

)

select
    providers.provider_id,
    cast(providers.is_flagged as integer) as label,
    volume.total_claims,
    volume.unique_patients,
    volume.active_days,
    cast(cast(volume.total_claims as float) / nullif(volume.unique_patients, 0) as numeric(8, 2))
        as claims_per_patient,
    cast(cast(volume.total_claims as float) / nullif(volume.active_days, 0) as numeric(8, 2))
        as claims_per_active_day,
    volume.inpatient_claims,
    volume.outpatient_claims,
    cast(cast(volume.inpatient_claims as float) / nullif(volume.total_claims, 0) as numeric(5, 4))
        as inpatient_ratio,
    cast(amounts.total_reimbursed as numeric(14, 2)) as total_reimbursed,
    cast(amounts.avg_claim_amount as numeric(12, 2)) as avg_claim_amount,
    cast(amounts.stddev_claim_amount as numeric(12, 2)) as stddev_claim_amount,
    cast(amounts.median_claim as numeric(12, 2)) as median_claim,
    cast(amounts.max_claim_amount as numeric(12, 2)) as max_claim_amount,
    cast(amounts.stddev_claim_amount / nullif(amounts.avg_claim_amount, 0) as numeric(6, 4))
        as coefficient_of_variation,
    velocity.peak_daily_claims,
    cast(velocity.avg_daily_claims as numeric(6, 2)) as avg_daily_claims,
    diagnoses.avg_diagnoses_per_claim,
    cast(diagnoses.max_diagnoses_per_claim as bigint) as max_diagnoses_per_claim,
    diagnoses.claims_with_9plus_diagnoses,
    cast(patient_risk.avg_patient_risk_score as numeric(5, 4)) as avg_patient_risk_score,
    cast(patient_risk.pct_high_risk_patients as numeric(5, 4)) as pct_high_risk_patients,
    cast(patient_risk.avg_patient_chronic_count as numeric(5, 2)) as avg_patient_chronic_count,
    physicians.distinct_attending_physicians,
    physicians.distinct_operating_physicians,
    signals.lr_oof_score,
    signals.billing_quartile,
    signals.is_velocity_outlier,
    case
        when signals.is_model_hit and signals.billing_quartile = 'Q4 (Highest)' and signals.is_velocity_outlier
            then 'Critical'
        when signals.is_model_hit and signals.billing_quartile = 'Q4 (Highest)' then 'High'
        when signals.is_model_hit then 'Review'
        when signals.billing_quartile = 'Q4 (Highest)' or signals.is_velocity_outlier then 'Watch'
        else 'Normal'
    end as risk_flag
from {{ ref('dim_provider') }} as providers
left join provider_volume as volume on providers.provider_id = volume.provider_id
left join provider_amounts as amounts on providers.provider_id = amounts.provider_id
left join provider_velocity as velocity on providers.provider_id = velocity.provider_id
left join provider_diagnoses as diagnoses on providers.provider_id = diagnoses.provider_id
left join provider_patient_risk as patient_risk on providers.provider_id = patient_risk.provider_id
left join provider_physicians as physicians on providers.provider_id = physicians.provider_id
left join signals on providers.provider_id = signals.provider_id
