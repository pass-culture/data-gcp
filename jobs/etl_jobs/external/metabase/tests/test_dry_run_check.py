from __future__ import annotations

from unittest.mock import MagicMock

from api.models import Card
from main import _find_broken_rewrites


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
