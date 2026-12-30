"""The MLflow run of a DAG run is tied to its run folder on GCS: created once, resumed by every step."""

from contextlib import contextmanager
from types import SimpleNamespace

import pytest

import src.common.mlflow as tracking

RUN_PATH = "gs://bucket/linkage_item_dev/linkage_20261230T060000"


class FakeFs:
    """In-memory stand-in for gcsfs.GCSFileSystem."""

    files: dict[str, str] = {}

    def exists(self, path):
        return path in self.files

    @contextmanager
    def open(self, path, mode):
        if mode == "r":
            yield SimpleNamespace(read=lambda: self.files[path])
        else:
            chunks = []
            yield SimpleNamespace(write=chunks.append)
            self.files[path] = "".join(chunks)


class FakeMlflow:
    def __init__(self):
        self.started = []
        self.params = []
        self.metrics = []

    @contextmanager
    def start_run(self, **kwargs):
        self.started.append(kwargs)
        run_id = kwargs.get("run_id") or f"new-{len(self.started)}"
        yield SimpleNamespace(info=SimpleNamespace(run_id=run_id))

    def log_params(self, params):
        self.params.append(params)

    def log_metrics(self, metrics):
        self.metrics.append(metrics)


@pytest.fixture
def fake(monkeypatch):
    FakeFs.files = {}
    fake_mlflow = FakeMlflow()
    monkeypatch.setattr(tracking.gcsfs, "GCSFileSystem", FakeFs)
    monkeypatch.setattr(tracking, "mlflow", fake_mlflow)
    monkeypatch.setattr(tracking, "connect_remote_mlflow", lambda: None)
    monkeypatch.setattr(
        tracking,
        "get_mlflow_experiment",
        lambda name: SimpleNamespace(experiment_id="1"),
    )
    return fake_mlflow


def test_start_run_creates_the_run_and_stores_its_id_in_the_run_folder(fake):
    run_id = tracking.start_run(
        run_path=RUN_PATH, run_name="run_2026-12-30", tags={}, params={"a": "1"}
    )
    assert run_id == "new-1"
    assert FakeFs.files[f"{RUN_PATH}/mlflow_run_id.txt"] == "new-1"
    assert fake.started[0]["run_name"] == "run_2026-12-30"
    assert fake.started[0]["run_id"] is None


def test_start_run_retried_resumes_the_same_run(fake):
    first = tracking.start_run(run_path=RUN_PATH, run_name="n", tags={}, params={})
    second = tracking.start_run(run_path=RUN_PATH, run_name="n", tags={}, params={})
    assert second == first
    assert fake.started[1]["run_id"] == first
    assert fake.started[1]["run_name"] is None


def test_another_run_folder_gets_its_own_run(fake):
    first = tracking.start_run(run_path=RUN_PATH, run_name="n", tags={}, params={})
    other = tracking.start_run(
        run_path=RUN_PATH.replace("060000", "070000"), run_name="n", tags={}, params={}
    )
    assert other != first


def test_steps_log_to_the_run_of_their_run_folder(fake):
    run_id = tracking.start_run(run_path=RUN_PATH, run_name="n", tags={}, params={})
    tracking.log_metrics_to_run(RUN_PATH, {"matches_product_count": 3})
    assert fake.started[-1]["run_id"] == run_id
    assert fake.metrics[-1] == {"matches_product_count": 3.0}


def test_steps_fail_when_start_run_did_not_run(fake):
    with pytest.raises(RuntimeError, match="No MLflow run"):
        tracking.log_metrics_to_run(RUN_PATH, {"a": 1})
