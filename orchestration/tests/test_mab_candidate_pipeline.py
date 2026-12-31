from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from airflow.exceptions import AirflowException

from jobs.api import mab_candidate_pipeline as pipeline


def test_candidate_pipeline_is_manual_and_waits_for_dbt():
    dag = pipeline.dag
    assert dag.schedule_interval is None
    assert dag.get_task("wait_for_dbt_run_dag_end").upstream_task_ids == {
        "confirm_staging"
    }
    assert dag.get_task("publish_features").upstream_task_ids == {"build_features"}
    assert dag.get_task("end").upstream_task_ids == {
        "publish_features",
        "build_reward_candidates",
    }


def test_staging_guard_requires_explicit_boolean(monkeypatch):
    monkeypatch.setattr(pipeline, "ENV_SHORT_NAME", "stg")
    monkeypatch.setattr(pipeline, "GCP_PROJECT_ID", "passculture-data-ehp")
    pipeline.check_staging(True)
    for value in (False, "False", "True", None):
        with pytest.raises(AirflowException):
            pipeline.check_staging(value)
    monkeypatch.setattr(pipeline, "GCP_PROJECT_ID", "pc-data-stg")
    with pytest.raises(AirflowException):
        pipeline.check_staging(True)


def test_confirmation_template_renders_as_boolean():
    task = pipeline.dag.get_task("confirm_staging")
    for value in (True, False):
        rendered = task.render_template(
            task.op_kwargs["enable_candidate_sync"],
            {"params": {"enable_candidate_sync": value}},
        )
        assert rendered is value


def test_build_keeps_training_validation_disabled(monkeypatch):
    run = Mock()
    monkeypatch.setattr(pipeline, "run_dbt_command", run)
    monkeypatch.setattr(pipeline, "ENV_SHORT_NAME", "stg")
    monkeypatch.setattr(pipeline, "GCP_PROJECT_ID", "passculture-data-ehp")
    today = datetime.now(timezone.utc).date()
    pipeline.build_models(["mrt_reco__mab_reward"], today.isoformat())
    args, kwargs = run.call_args
    assert args[0] == ["build", "--select", "mrt_reco__mab_reward"]
    assert kwargs["params"]["target"] == "stg"
    assert kwargs["dbt_vars"]["execution_date"] == today.isoformat()
    assert kwargs["dbt_vars"]["mab_attribution_validated"] is False
    assert kwargs["dbt_vars"]["mab_historical_metadata_validated"] is False
    with pytest.raises(AirflowException, match="historical backfills"):
        pipeline.build_models(
            ["ml_feat__mab_user_features"], (today - timedelta(days=1)).isoformat()
        )
    run.assert_called_once()
