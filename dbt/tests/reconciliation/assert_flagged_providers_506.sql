{{ reconcile_metric('flagged_providers', 506, "select count(*) from " ~ ref('dim_provider') ~ " where is_flagged") }}
