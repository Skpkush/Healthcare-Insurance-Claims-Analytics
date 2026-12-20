{#- Rename and cast the columns that inpatient and outpatient claim files share. -#}
{% macro stg_claim_columns() -%}
        {{ clean_text('claimid') }} as claim_id,
        {{ clean_text('beneid') }} as beneficiary_id,
        {{ clean_text('provider') }} as provider_id,
        cast({{ clean_text('claimstartdt') }} as date) as claim_start_date,
        cast({{ clean_text('claimenddt') }} as date) as claim_end_date,
        cast({{ clean_text('inscclaimamtreimbursed') }} as numeric(12, 2)) as reimbursed_usd,
        cast({{ clean_text('deductibleamtpaid') }} as numeric(12, 2)) as deductible_paid_usd,
        {{ clean_text('attendingphysician') }} as attending_physician_id,
        {{ clean_text('operatingphysician') }} as operating_physician_id,
        {{ clean_text('otherphysician') }} as other_physician_id,
        {{ clean_code('clmadmitdiagnosiscode') }} as admit_diagnosis_code,
        {%- for i in range(1, 11) %}
        {{ clean_code('clmdiagnosiscode_' ~ i) }} as diagnosis_code_{{ i }},
        {%- endfor %}
        {%- for i in range(1, 7) %}
        {{ clean_code('clmprocedurecode_' ~ i) }} as procedure_code_{{ i }},
        {%- endfor %}
{%- endmacro %}
