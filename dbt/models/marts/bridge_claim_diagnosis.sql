{{
    config(
        indexes=[
            {'columns': ['claim_id']},
            {'columns': ['diagnosis_code']}
        ]
    )
}}

select
    claim_id,
    cast(diagnosis_position as smallint) as diagnosis_position,
    diagnosis_code,
    diagnosis_position = 1 as is_primary
from {{ ref('int_claim_diagnoses_unpivoted') }}
