-- Every diagnosis code used by a train claim (positions 1-10 and the admitting code).
with

codes as (

    select diagnosis_code from {{ ref('int_claim_diagnoses_unpivoted') }}
    union
    select admit_diagnosis_code
    from {{ ref('int_claims_unioned') }}
    where admit_diagnosis_code is not null

)

select
    codes.diagnosis_code,
    icd9.description,
    icd9.description is not null as has_description
from codes
left join {{ ref('icd9_diagnosis_descriptions') }} as icd9
    on codes.diagnosis_code = icd9.diagnosis_code
