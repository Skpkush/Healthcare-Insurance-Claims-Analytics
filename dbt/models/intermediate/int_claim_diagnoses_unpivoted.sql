-- One row per (claim, diagnosis position). Empty positions are dropped.
select
    claims.claim_id,
    positions.diagnosis_position,
    positions.diagnosis_code
from {{ ref('int_claims_unioned') }} as claims
cross join
    lateral (
        values
        {%- for i in range(1, 11) %}
                ({{ i }}, claims.diagnosis_code_{{ i }}){{ "," if not loop.last }}
        {%- endfor %}
    ) as positions (diagnosis_position, diagnosis_code)
where positions.diagnosis_code is not null
