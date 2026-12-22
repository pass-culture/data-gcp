import subprocess

import src.tracking.run_context as run_context
from src.tracking.run_context import (
    build_run_name,
    build_run_params,
    build_run_tags,
    get_git_sha,
)


class TestBuildRunParams:
    def test_dag_params_are_prefixed_and_lists_json_encoded(self):
        params = build_run_params(
            {
                "identifier_linkage": "shadow",
                "preserved_link_methods": ["product_linkage"],
                "batch_size": 100000,
            },
            dag_run_id="scheduled__2026-12-23T20:00:00+00:00",
        )

        assert params["dag_identifier_linkage"] == "shadow"
        assert params["dag_preserved_link_methods"] == '["product_linkage"]'
        assert params["dag_batch_size"] == "100000"
        assert params["dag_run_id"] == "scheduled__2026-12-23T20:00:00+00:00"

    def test_matching_settings_are_logged_as_strings(self):
        params = build_run_params({}, dag_run_id="manual")

        assert params["product_oeuvre_method"] == "jarowinkler"
        assert params["product_oeuvre_threshold"] == "0.9"
        assert params["offer_oeuvre_threshold"] == "0.95"
        assert params["retrieval_distance_upper_bound"] == "0.1"
        assert all(isinstance(value, str) for value in params.values())


class TestRunIdentity:
    def test_run_name_holds_env_mode_and_dag_run_id(self, monkeypatch):
        monkeypatch.setattr(run_context, "ENV_SHORT_NAME", "stg")
        assert (
            build_run_name({"identifier_linkage": "live"}, "manual__1")
            == "stg_live_manual__1"
        )

    def test_tags_default_to_unknown(self):
        tags = build_run_tags({}, "manual__1", "abc")

        assert tags["identifier_linkage"] == "unknown"
        assert tags["branch"] == "unknown"
        assert tags["git_sha"] == "abc"
        assert tags["dag_run_id"] == "manual__1"

    def test_git_sha_is_unknown_when_git_fails(self, monkeypatch):
        def fail(*args, **kwargs):
            raise subprocess.CalledProcessError(128, "git")

        monkeypatch.setattr(run_context.subprocess, "run", fail)
        assert get_git_sha() == "unknown"
