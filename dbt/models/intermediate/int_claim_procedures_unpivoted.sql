-- One row per (claim, procedure position). Empty positions are dropped.
select
    claims.claim_id,
    positions.procedure_position,
    positions.procedure_code
from {{ ref('int_claims_unioned') }} as claims
cross join
    lateral (
        values
        {%- for i in range(1, 7) %}
                ({{ i }}, claims.procedure_code_{{ i }}){{ "," if not loop.last }}
        {%- endfor %}
    ) as positions (procedure_position, procedure_code)
where positions.procedure_code is not null
