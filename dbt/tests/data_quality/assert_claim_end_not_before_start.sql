-- A claim cannot end before it starts.
select
    claim_id,
    claim_start_date,
    claim_end_date
from {{ ref('fct_claims') }}
where claim_end_date < claim_start_date
