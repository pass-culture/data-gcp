from __future__ import annotations

from unittest.mock import MagicMock, patch

from typer.testing import CliRunner

from api.client import MetabaseClient
from api.models import Card
from main import _find_broken_rewrites, app


def _card(card_id: int) -> Card:
    stage = {"lib/type": "mbql.stage/native", "native": "SELECT 1"}
    return Card.model_validate(
        {"id": card_id, "name": "c", "dataset_query": {"lib/type": "mbql/query", "database": 2, "stages": [stage]}}
    )


class TestFindBrokenRewrites:
    def test_only_cards_broken_by_the_rewrite_are_returned(self) -> None:
        # Given: card 1 runs, card 2 is broken by the rewrite, card 3 already failed before
        client = MagicMock()
        client.run_query.side_effect = [None, "Access Denied", "Syntax error"]
        client.run_card.side_effect = [None, "Syntax error"]

        # When
        broken = _find_broken_rewrites(client, {1: _card(1), 2: _card(2), 3: _card(3)})

        # Then
        assert broken == [2]
        client.put_card.assert_not_called()
        assert client.run_query.call_args.args[0]["lib/type"] == "mbql/query"


class TestMigrateDryRun:
    def test_exits_with_error_when_a_rewritten_query_fails(self, tmp_path) -> None:
        # Given: the rewritten query fails while the current card runs
        tables_file = tmp_path / "tables.json"
        tables_file.write_text('{"raw.t": {"target_table": "pc-data-x.raw.t"}}')
        card = _card(1)
        card.dataset_query.stages[0]["native"] = "SELECT * FROM raw.t"
        client = MagicMock()
        client.get_card.return_value = card
        client.find_table_id.return_value = None
        client.run_query.return_value = "Access Denied"
        client.run_card.return_value = None
        # When
        with (
            patch("main._connect", return_value=client),
            patch("main._build_table_catalog", return_value={}),
            patch("main.build_dashboard_dependency_cache", return_value={}),
        ):
            result = CliRunner().invoke(
                app,
                ["migrate", "--dry-run", "--card-ids", "1", "--database-name", "db", "--tables-file", str(tables_file)],
            )
        # Then
        assert result.exit_code == 1
        client.run_query.assert_called_once()
        client.put_card.assert_not_called()

    def test_checks_each_card_once_with_every_table_rewritten(self, tmp_path) -> None:
        # Given: one card reading two moved tables
        tables_file = tmp_path / "tables.json"
        tables_file.write_text(
            '{"raw.t": {"target_table": "pc-data-x.raw.t"}, "raw.u": {"target_table": "pc-data-x.raw.u"}}'
        )
        card = _card(1)
        card.dataset_query.stages[0]["native"] = "SELECT * FROM raw.t JOIN raw.u USING (id)"
        client = MagicMock()
        client.get_card.return_value = card
        client.find_table_id.return_value = None
        client.run_query.return_value = None
        # When
        with (
            patch("main._connect", return_value=client),
            patch("main._build_table_catalog", return_value={}),
            patch("main.build_dashboard_dependency_cache", return_value={}),
        ):
            result = CliRunner().invoke(
                app,
                ["migrate", "--dry-run", "--card-ids", "1", "--database-name", "db", "--tables-file", str(tables_file)],
            )
        # Then
        assert result.exit_code == 0
        client.run_query.assert_called_once()
        query = client.run_query.call_args.args[0]["stages"][0]["native"]
        assert query == "SELECT * FROM `pc-data-x.raw.t` JOIN `pc-data-x.raw.u` USING (id)"


class TestRejectedQuery:
    def test_returns_the_reason_of_a_400(self) -> None:
        # Given: Metabase rejects the query
        client = MetabaseClient.__new__(MetabaseClient)
        client.host = "http://metabase"
        client.session = MagicMock()
        client.session.post.return_value = MagicMock(status_code=400, text="missing value")
        # When / Then
        assert client.run_query({}) == "missing value"
        assert client.run_card(1) == "missing value"
