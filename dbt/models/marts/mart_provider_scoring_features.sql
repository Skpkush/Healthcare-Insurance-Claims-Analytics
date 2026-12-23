{{ config(pre_hook="set local work_mem = '128MB'") }}

-- The same 24 features as mart_provider_features for the samples that are scored, not trained on:
-- each half of 2009 for train providers, and the unlabelled Test providers.
with

claims as (

    select * from {{ ref('int_scoring_claims') }}

),

daily_volume as (

    select
        sample_name,
        provider_id,
        claim_start_date,
        count(*) as claim_count
    from claims
    group by sample_name, provider_id, claim_start_date

),

{{ provider_feature_ctes('daily_volume', ref('int_scoring_patient_risk'), grain=['sample_name', 'provider_id']) }}

select
    volume.sample_name || '|' || volume.provider_id as sample_provider_key,
    volume.sample_name,
    volume.provider_id,
    cast(providers.is_flagged as integer) as label,
    {{ provider_feature_columns() }}
from provider_volume as volume
inner join {{ ref('stg_kaggle__providers') }} as providers
    on volume.provider_id = providers.provider_id
left join provider_amounts as amounts
    on volume.sample_name = amounts.sample_name and volume.provider_id = amounts.provider_id
left join provider_velocity as velocity
    on volume.sample_name = velocity.sample_name and volume.provider_id = velocity.provider_id
left join provider_diagnoses as diagnoses
    on volume.sample_name = diagnoses.sample_name and volume.provider_id = diagnoses.provider_id
left join provider_patient_risk as patient_risk
    on volume.sample_name = patient_risk.sample_name and volume.provider_id = patient_risk.provider_id
left join provider_physicians as physicians
    on volume.sample_name = physicians.sample_name and volume.provider_id = physicians.provider_id
