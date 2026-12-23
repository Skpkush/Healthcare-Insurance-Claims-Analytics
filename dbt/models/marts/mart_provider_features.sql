-- Port of ml/features/01_provider_features.sql (mv_provider_features).
-- Column names, order, types and rounding are kept identical so the saved v1 models
-- (ml/models/*.joblib) can score this table directly. The feature logic is in
-- macros/provider_features.sql. Do not rename columns there.

with

claims as (

    select * from {{ ref('fct_claims') }}

),

{{ provider_feature_ctes(ref('int_provider_daily_volume'), ref('mart_patient_risk')) }},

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
    {{ provider_feature_columns() }},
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
