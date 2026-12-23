{#-
    The provider feature logic, shared by mart_provider_features (the training matrix) and
    mart_provider_scoring_features (half-years and the unlabelled Test providers), so the saved
    models always see features built the same way.

    provider_feature_ctes expects a CTE named claims with: the grain columns, beneficiary_id,
    claim_start_date, claim_type, reimbursed_usd, diagnosis_count, attending_physician_id and
    operating_physician_id. grain must include provider_id.
-#}
{% macro provider_feature_ctes(daily_volume, patient_risk, grain=['provider_id']) -%}
provider_volume as (

    select
        {{ grain | join(', ') }},
        count(*) as total_claims,
        count(distinct beneficiary_id) as unique_patients,
        count(distinct claim_start_date) as active_days,
        count(*) filter (where claim_type = 'inpatient') as inpatient_claims,
        count(*) filter (where claim_type = 'outpatient') as outpatient_claims
    from claims
    group by {{ grain | join(', ') }}

),

provider_amounts as (

    select
        {{ grain | join(', ') }},
        sum(reimbursed_usd) as total_reimbursed,
        avg(reimbursed_usd) as avg_claim_amount,
        stddev(reimbursed_usd) as stddev_claim_amount,
        percentile_cont(0.5) within group (order by reimbursed_usd) as median_claim,
        max(reimbursed_usd) as max_claim_amount
    from claims
    group by {{ grain | join(', ') }}

),

provider_velocity as (

    select
        {{ grain | join(', ') }},
        max(claim_count) as peak_daily_claims,
        avg(claim_count) as avg_daily_claims
    from {{ daily_volume }}
    group by {{ grain | join(', ') }}

),

provider_diagnoses as (

    -- Claims with no diagnosis rows count as null, as in the original LEFT JOIN.
    select
        {{ grain | join(', ') }},
        cast(avg(nullif(diagnosis_count, 0)) as numeric(5, 2)) as avg_diagnoses_per_claim,
        max(nullif(diagnosis_count, 0)) as max_diagnoses_per_claim,
        count(*) filter (where diagnosis_count >= 9) as claims_with_9plus_diagnoses
    from claims
    group by {{ grain | join(', ') }}

),

provider_patient_risk as (

    -- Claim-weighted: a patient with many claims counts once per claim.
    select
        {% for column in grain %}claims.{{ column }}, {% endfor %}
        avg(patient_risk_scores.risk_score) as avg_patient_risk_score,
        cast(count(*) filter (where patient_risk_scores.risk_tier = 'High') as float)
        / nullif(count(*), 0) as pct_high_risk_patients,
        avg(patient_risk_scores.chronic_count) as avg_patient_chronic_count
    from claims
    inner join {{ patient_risk }} as patient_risk_scores
        on claims.beneficiary_id = patient_risk_scores.beneficiary_id
        {%- for column in grain if column != 'provider_id' %}
            and claims.{{ column }} = patient_risk_scores.{{ column }}
        {%- endfor %}
    group by {% for column in grain %}claims.{{ column }}{{ ', ' if not loop.last }}{% endfor %}

),

provider_physicians as (

    select
        {{ grain | join(', ') }},
        count(distinct attending_physician_id) as distinct_attending_physicians,
        count(distinct operating_physician_id) as distinct_operating_physicians
    from claims
    group by {{ grain | join(', ') }}

)
{%- endmacro %}


{#- The 24 feature columns. Names, order, types and rounding match the saved v1 models. -#}
{% macro provider_feature_columns() -%}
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
    physicians.distinct_operating_physicians
{%- endmacro %}
