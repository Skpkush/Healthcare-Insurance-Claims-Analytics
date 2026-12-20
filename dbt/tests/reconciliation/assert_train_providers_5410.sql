{{ reconcile_metric('train_providers', 5410, "select count(*) from " ~ ref('dim_provider')) }}
