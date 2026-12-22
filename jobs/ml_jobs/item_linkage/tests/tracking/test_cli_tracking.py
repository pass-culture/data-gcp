from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import cli.tracking as tracking


def test_start_run_prints_run_id_last(monkeypatch, capsys):
    run = SimpleNamespace(info=SimpleNamespace(run_id="abc123"))

    @contextmanager
    def fake_start_linkage_run(*, new_run=False):
        assert new_run
        yield run

    monkeypatch.setattr(tracking, "start_linkage_run", fake_start_linkage_run)
    mlflow = MagicMock()
    monkeypatch.setattr(tracking, "mlflow", mlflow)

    tracking.start_run(
        params='{"identifier_linkage": "shadow"}', dag_run_id="manual__1"
    )

    mlflow.log_params.assert_called_once()
    assert capsys.readouterr().out.strip().splitlines()[-1] == "abc123"
