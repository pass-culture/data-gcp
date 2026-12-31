---
description: "Use when working on MAB tracking, attribution, training, or feature synchronization."
applyTo: "orchestration/dags/data_gcp_dbt/models/intermediate/firebase/native/**/*.sql, orchestration/dags/data_gcp_dbt/models/intermediate/pcreco/**/*.sql, orchestration/dags/data_gcp_dbt/models/machine_learning/recommendation/**/*.sql, orchestration/dags/data_gcp_dbt/models/machine_learning/feature/**/*.sql, orchestration/dags/jobs/api/sync_bigquery_to_cloudsql_recommendation_tables.py, orchestration/dags/jobs/crons.py, jobs/etl_jobs/internal/sync_recommendation/**/*.py, jobs/etl_jobs/internal/sync_recommendation/**/*.sql, jobs/ml_jobs/algo_training/**/*.py, jobs/ml_jobs/graph_recommendation/**/*.py, jobs/ml_jobs/retrieval_vector/**/*.py, jobs/ml_jobs/ranking_endpoint/**/*.py"
---

For MAB work, distinguish existing recommendation telemetry from the target design in
`docs/ADR-001-contextual-mab.md`. The current sink and displayed-offer models are not
an item-level MAB reward pipeline.

Validate ViewItem key coverage, duplicates, and legacy timestamp handling before using
it as the seen-item gate. Attribute events within 24 hours of the decision timestamp.
Do not invent duplicate-click rules, diversity formulas or weights, propensity storage,
feature freshness and null policies, or cold-start fallbacks; raise unresolved decisions.

Keep the item-level contract and exact serving snapshot aligned across dbt, feature
sync, training, and `api-data`. Do not run real GCP/Vertex training or deployment as validation.
