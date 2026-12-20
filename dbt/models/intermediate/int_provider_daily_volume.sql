-- Claims per provider per claim start date (train split).
select
    provider_id,
    claim_start_date,
    count(*) as claim_count
from {{ ref('int_claims_unioned') }}
group by provider_id, claim_start_date
