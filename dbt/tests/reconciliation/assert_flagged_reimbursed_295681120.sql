{% set recompute %}
select sum(claims.reimbursed_usd)
from {{ ref('fct_claims') }} as claims
inner join {{ ref('dim_provider') }} as providers on claims.provider_id = providers.provider_id
where providers.is_flagged
{% endset %}
{{ reconcile_metric('flagged_reimbursed_usd', 295681120, recompute) }}
