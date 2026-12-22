from src.tracking.run_context import build_run_params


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
