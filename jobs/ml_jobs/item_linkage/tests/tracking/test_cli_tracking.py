from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import cli.tracking as tracking


def test_start_run_prints_run_id_last(monkeypatch, capsys):
    run = SimpleNamespace(info=SimpleNamespace(run_id="abc123"))

    @contextmanager
    def fake_start_linkage_run(*, new_run=False, run_name=None, tags=None):
        assert new_run
        started.update(run_name=run_name, tags=tags)
        yield run

    started = {}
    monkeypatch.setattr(tracking, "start_linkage_run", fake_start_linkage_run)
    mlflow = MagicMock()
    monkeypatch.setattr(tracking, "mlflow", mlflow)
    monkeypatch.setattr(tracking, "get_git_sha", lambda: "sha1")

    tracking.start_run(
        params='{"identifier_linkage": "shadow"}', dag_run_id="manual__1"
    )

    mlflow.log_params.assert_called_once()
    assert capsys.readouterr().out.strip().splitlines()[-1] == "abc123"
    assert started["run_name"].endswith("_shadow_manual__1")
    assert started["tags"]["git_sha"] == "sha1"
    assert started["tags"]["identifier_linkage"] == "shadow"
