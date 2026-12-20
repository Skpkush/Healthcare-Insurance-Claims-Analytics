{{ reconcile_metric('total_reimbursed_usd', 556543140, "select sum(reimbursed_usd) from " ~ ref('fct_claims')) }}
