from datetime import date
from unittest.mock import Mock

import pytest
from google.cloud.bigquery import SchemaField, _pandas_helpers

import orchestrations_client
from batch_client import BatchAPIError
from import_orchestrations import SCHEMAS, extract, to_dataframe
from orchestrations_client import (
    OrchestrationsClient,
    may_have_stats_since,
    to_message_rows,
    to_stats_rows,
)

# Payloads follow the examples of the Batch API specification.
AB_TEST_STATS = {
    "id": "orchestration_1",
    "details": [
        {
            "date": "2025-03-18",
            "sent": 972,
            "unique_open": 209,
            "unique_direct_open": 159,
            "platforms": [
                {"platform": "ANDROID", "sent": 420},
                {"platform": "IOS", "sent": 552},
            ],
            "versions": [
                {
                    "version": "a",
                    "sent": 486,
                    "platforms": [{"platform": "IOS", "sent": 276}],
                },
                {"version": "b", "sent": 486},
            ],
            "control_group": {"size": 250, "unique_conversions": 6},
        }
    ],
}
CAMPAIGN = {
    "id": "orchestration_1",
    "type": "campaign",
    "name": "Soldes",
    "channels": ["push"],
    "platforms": ["ios", "android"],
    "start_time": "2026-04-20T14:00:00Z",
}
CAMPAIGN_DETAILS = {
    **CAMPAIGN,
    "messages": [
        {
            "push_content": {
                "title": "Titre",
                "body": "Texte",
                "ios": {"deeplink": "https://example.com/?utm_campaign=promo&x=1"},
            }
        }
    ],
}


def fake_response(payload, status_code=200):
    return Mock(status_code=status_code, json=lambda: payload, text=str(payload))


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(orchestrations_client, "MIN_SECONDS_BETWEEN_CALLS", 0)
    client = OrchestrationsClient(rest_api_key="secret", project_key="project_1")
    client.session.get = Mock()
    return client


def test_stats_are_flattened_by_breakdown_and_platform():
    rows = to_stats_rows(AB_TEST_STATS)

    sent = {
        (row["breakdown"], row["breakdown_id"], row["platform"]): row.get("sent")
        for row in rows
    }
    assert sent == {
        ("total", None, "all"): 972,
        ("total", None, "android"): 420,
        ("total", None, "ios"): 552,
        ("version", "a", "all"): 486,
        ("version", "a", "ios"): 276,
        ("version", "b", "all"): 486,
        ("control_group", None, "all"): None,
    }
    assert rows[-1]["targeted"] == 250


def test_messages_have_one_row_per_platform():
    ios, android = to_message_rows(CAMPAIGN_DETAILS)

    assert (ios["platform"], ios["utm_campaign"]) == ("ios", "promo")
    assert (android["platform"], android["utm_campaign"]) == ("android", None)
    assert android["title"] == "Titre"


@pytest.mark.parametrize(
    ("orchestration", "expected"),
    [
        ({"type": "campaign", "start_time": "2026-01-10T10:00:00Z"}, True),
        ({"type": "campaign", "start_time": "2026-01-09T10:00:00Z"}, False),
        ({"type": "campaign"}, True),
        ({"type": "trigger", "start_time": "2025-01-01T10:00:00Z"}, True),
        ({"type": "trigger", "end_time": "2025-01-01T10:00:00Z"}, False),
    ],
)
def test_may_have_stats_since(orchestration, expected):
    assert may_have_stats_since(orchestration, date(2026, 1, 10)) is expected


def test_list_follows_the_cursor(client):
    client.session.get.side_effect = [
        fake_response(
            {"orchestrations": [{"id": "1"}], "has_more": True, "next_from": "abc="}
        ),
        fake_response({"orchestrations": [{"id": "2"}], "has_more": False}),
    ]

    assert [o["id"] for o in client.list_orchestrations()] == ["1", "2"]
    assert client.session.get.call_args.kwargs["params"]["from"] == "abc="


def test_api_error_reports_route_and_message_without_the_key(client):
    client.session.get.return_value = fake_response(
        {"error_message": "invalid key"}, status_code=401
    )

    with pytest.raises(
        BatchAPIError, match="orchestrations/list.*401.*invalid key"
    ) as e:
        client.list_orchestrations()
    assert "secret" not in str(e.value)


@pytest.mark.parametrize("has_data", [True, False])
def test_extracted_tables_match_the_bigquery_schemas(client, has_data):
    responses = [
        fake_response({"orchestrations": [CAMPAIGN] if has_data else []}),
        fake_response(AB_TEST_STATS),
        fake_response(CAMPAIGN_DETAILS),
    ]
    client.session.get.side_effect = responses

    tables = extract(client, date(2026, 4, 1), date(2026, 4, 30))

    assert set(tables) == set(SCHEMAS)
    for name, rows in tables.items():
        df = to_dataframe(rows, SCHEMAS[name], date(2026, 4, 30))
        fields = [SchemaField(column, type_) for column, type_ in SCHEMAS[name].items()]
        assert _pandas_helpers.dataframe_to_arrow(df, fields).num_rows == len(rows)
        assert bool(rows) is has_data
