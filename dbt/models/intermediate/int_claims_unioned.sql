-- The one place inpatient and outpatient claims are combined. Train split only:
-- the marts hold labelled data so reconciliation figures need no filters.
{%- set shared_columns = [
    'claim_id', 'beneficiary_id', 'provider_id', 'claim_start_date', 'claim_end_date',
    'reimbursed_usd', 'deductible_paid_usd', 'attending_physician_id',
    'operating_physician_id', 'other_physician_id', 'admit_diagnosis_code'
] -%}
{%- for i in range(1, 11) %}{% do shared_columns.append('diagnosis_code_' ~ i) %}{% endfor -%}
{%- for i in range(1, 7) %}{% do shared_columns.append('procedure_code_' ~ i) %}{% endfor %}

with

inpatient as (

    select
        {%- for column in shared_columns %}
            {{ column }},
        {%- endfor %}
        admission_date,
        discharge_date,
        diagnosis_group_code,
        'inpatient' as claim_type
    from {{ ref('stg_kaggle__inpatient_claims') }}
    where dataset_split = 'train'

),

outpatient as (

    select
        {%- for column in shared_columns %}
            {{ column }},
        {%- endfor %}
        cast(null as date) as admission_date,
        cast(null as date) as discharge_date,
        cast(null as text) as diagnosis_group_code,
        'outpatient' as claim_type
    from {{ ref('stg_kaggle__outpatient_claims') }}
    where dataset_split = 'train'

)

select * from inpatient
union all
select * from outpatient
