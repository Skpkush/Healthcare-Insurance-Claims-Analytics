-- The train and test beneficiary files overlap (identical rows for shared IDs),
-- so the union is reduced to one row per beneficiary, preferring the train file.
{% set chronic = {
    'alzheimer': 'chroniccond_alzheimer',
    'heart_failure': 'chroniccond_heartfailure',
    'kidney_disease': 'chroniccond_kidneydisease',
    'cancer': 'chroniccond_cancer',
    'obstr_pulmonary': 'chroniccond_obstrpulmonary',
    'depression': 'chroniccond_depression',
    'diabetes': 'chroniccond_diabetes',
    'ischemic_heart': 'chroniccond_ischemicheart',
    'osteoporosis': 'chroniccond_osteoporasis',
    'rheumatoid_arthritis': 'chroniccond_rheumatoidarthritis',
    'stroke': 'chroniccond_stroke'
} %}

with

unioned as (

    select
        *,
        'train' as source_split
    from {{ source('kaggle', 'train_beneficiary') }}
    union all
    select
        *,
        'test' as source_split
    from {{ source('kaggle', 'test_beneficiary') }}

),

renamed as (

    select
        {{ clean_text('beneid') }} as beneficiary_id,
        cast({{ clean_text('dob') }} as date) as birth_date,
        cast({{ clean_text('dod') }} as date) as death_date,
        cast({{ clean_text('gender') }} as smallint) as gender_code,
        cast({{ clean_text('race') }} as smallint) as race_code,
        cast({{ clean_text('state') }} as smallint) as state_code,
        cast({{ clean_text('county') }} as integer) as county_code,
        coalesce({{ clean_text('renaldiseaseindicator') }} = 'Y', false) as has_renal_disease,
        {%- for name, col in chronic.items() %}
            coalesce({{ clean_text(col) }} = '1', false) as has_chronic_{{ name }},
        {%- endfor %}
        cast({{ clean_text('noofmonths_partacov') }} as smallint) as part_a_coverage_months,
        cast({{ clean_text('noofmonths_partbcov') }} as smallint) as part_b_coverage_months,
        cast({{ clean_text('ipannualreimbursementamt') }} as numeric(12, 2)) as ip_annual_reimbursement_usd,
        cast({{ clean_text('ipannualdeductibleamt') }} as numeric(12, 2)) as ip_annual_deductible_usd,
        cast({{ clean_text('opannualreimbursementamt') }} as numeric(12, 2)) as op_annual_reimbursement_usd,
        cast({{ clean_text('opannualdeductibleamt') }} as numeric(12, 2)) as op_annual_deductible_usd,
        source_split
    from unioned

)

select distinct on (beneficiary_id) *
from renamed
order by beneficiary_id asc, source_split desc
