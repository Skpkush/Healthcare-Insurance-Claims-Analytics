{{
    config(
        indexes=[
            {'columns': ['claim_id']},
            {'columns': ['procedure_code']}
        ]
    )
}}

select
    claim_id,
    cast(procedure_position as smallint) as procedure_position,
    procedure_code
from {{ ref('int_claim_procedures_unpivoted') }}
