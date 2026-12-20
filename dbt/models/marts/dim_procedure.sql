-- Every procedure code used by a train claim.
select distinct procedure_code
from {{ ref('int_claim_procedures_unpivoted') }}
