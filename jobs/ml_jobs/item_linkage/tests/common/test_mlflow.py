from unittest.mock import MagicMock, patch

import src.common.mlflow as mlflow_tools


def _patch_mlflow(tmp_path, monkeypatch, run_id):
    monkeypatch.setattr(mlflow_tools, "RUN_ID_FILE", tmp_path / "mlflow_run_id.txt")
    run = MagicMock()
    run.info.run_id = run_id
    start_run = MagicMock()
    start_run.return_value.__enter__.return_value = run
    return [
        patch.object(mlflow_tools, "connect_remote_mlflow"),
        patch.object(
            mlflow_tools,
            "get_mlflow_experiment",
            return_value=MagicMock(experiment_id="exp-1"),
        ),
        patch.object(mlflow_tools.mlflow, "start_run", start_run),
    ], start_run


class TestStartLinkageRun:
    def test_first_step_creates_the_run_and_writes_its_id(self, tmp_path, monkeypatch):
        patches, start_run = _patch_mlflow(tmp_path, monkeypatch, "run-123")
        with (
            patches[0],
            patches[1],
            patches[2],
            mlflow_tools.start_linkage_run() as run,
        ):
            assert run.info.run_id == "run-123"

        assert start_run.call_args.kwargs["run_id"] is None
        assert mlflow_tools.RUN_ID_FILE.read_text() == "run-123"

    def test_next_steps_resume_the_same_run(self, tmp_path, monkeypatch):
        patches, start_run = _patch_mlflow(tmp_path, monkeypatch, "run-123")
        mlflow_tools.RUN_ID_FILE.write_text("run-123\n")
        with patches[0], patches[1], patches[2], mlflow_tools.start_linkage_run():
            pass

        assert start_run.call_args.kwargs["run_id"] == "run-123"
        assert start_run.call_args.kwargs["experiment_id"] == "exp-1"

    def test_new_run_ignores_a_leftover_run_id(self, tmp_path, monkeypatch):
        patches, start_run = _patch_mlflow(tmp_path, monkeypatch, "run-new")
        mlflow_tools.RUN_ID_FILE.write_text("run-old")
        with (
            patches[0],
            patches[1],
            patches[2],
            mlflow_tools.start_linkage_run(new_run=True),
        ):
            pass

        assert start_run.call_args.kwargs["run_id"] is None
        assert mlflow_tools.RUN_ID_FILE.read_text() == "run-new"


class TestRunNameAndTags:
    def test_new_run_gets_its_name_and_tags(self, tmp_path, monkeypatch):
        patches, start_run = _patch_mlflow(tmp_path, monkeypatch, "run-1")
        with (
            patches[0],
            patches[1],
            patches[2],
            mlflow_tools.start_linkage_run(
                new_run=True, run_name="stg_shadow_r", tags={"env": "stg"}
            ),
        ):
            pass

        assert start_run.call_args.kwargs["run_name"] == "stg_shadow_r"
        assert start_run.call_args.kwargs["tags"] == {"env": "stg"}

    def test_resumed_run_keeps_its_name(self, tmp_path, monkeypatch):
        patches, start_run = _patch_mlflow(tmp_path, monkeypatch, "run-1")
        mlflow_tools.RUN_ID_FILE.write_text("run-1")
        with (
            patches[0],
            patches[1],
            patches[2],
            mlflow_tools.start_linkage_run(run_name="ignored"),
        ):
            pass

        assert start_run.call_args.kwargs["run_name"] is None
