{#-
    Scale each risk input to [0, 1] with percent_rank, then weight it. Expects a CTE named inputs.
    partition_by ranks patients inside their own group. Weights live in dbt_project.yml (risk_weights).
-#}
{% macro patient_risk_score_ctes(partition_by=none) -%}
{%- set w = var('risk_weights') -%}
{%- set window = 'partition by ' ~ partition_by ~ ' ' if partition_by else '' -%}
normalized as (

    select
        *,
        percent_rank() over ({{ window }}order by age_years) as norm_age,
        percent_rank() over ({{ window }}order by chronic_count) as norm_chronic,
        percent_rank() over ({{ window }}order by claim_count) as norm_frequency,
        percent_rank() over ({{ window }}order by total_reimbursed_usd) as norm_amount,
        case when has_renal_disease then 1.0 else 0.0 end as norm_renal
    from inputs

),

scored as (

    select
        *,
        round(cast(
            norm_age * {{ w.age }}
            + norm_chronic * {{ w.chronic }}
            + norm_frequency * {{ w.frequency }}
            + norm_amount * {{ w.amount }}
            + norm_renal * {{ w.renal }}
            as numeric
        ), 4) as risk_score
    from normalized

)
{%- endmacro %}
