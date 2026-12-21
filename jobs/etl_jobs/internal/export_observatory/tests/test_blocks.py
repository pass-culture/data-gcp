import datetime as dt
from decimal import Decimal

from core import blocks
from core.config import COLLECTIVE_BOOKING_FIELDS, INDIVIDUAL_BOOKING_FIELDS
from tests.conftest import row


def test_to_number():
    assert blocks.to_number(12.0) == 12
    assert blocks.to_number(28.7) == 28.7
    assert blocks.to_number(Decimal("5")) == 5
    assert blocks.to_number(None) is None


def test_no_row_is_not_available():
    assert blocks.fields_block([], ["total_beneficiaries"]) == {
        "secret_status": "not_available"
    }


def test_null_field_is_listed():
    block = blocks.fields_block([row(a=1, b=None)], ["a", "b"])
    assert block == {"a": 1, "b": None, "field_status": {"b": "not_available"}}


def test_series_sorted_without_nulls():
    rows = [
        row(month="2026-12-01", rate=2.0),
        row(month="2026-10-01", rate=1.5),
        row(month="2026-11-01", rate=None),
    ]
    result = blocks.series(rows, "x", "X", "month", "rate")
    assert result["points"] == [["2026-10", 1.5], ["2026-12", 2]]
    assert result["last_value"] == 2


def booking_row(individual_secret, collective_secret):
    return row(
        is_individual_secret=individual_secret,
        is_collective_secret=collective_secret,
        total_bookings=None if individual_secret else 10,
        total_revenue_amount=None if individual_secret else 100,
        total_collective_bookings=None if collective_secret else 5,
        total_collective_amount_spent=None if collective_secret else 50,
    )


def booking(individual_secret, collective_secret):
    return blocks.cultural_partner_booking(
        [booking_row(individual_secret, collective_secret)],
        INDIVIDUAL_BOOKING_FIELDS,
        COLLECTIVE_BOOKING_FIELDS,
    )


def test_one_secret_channel_is_listed_by_field():
    assert booking(True, False)["field_status"] == {
        "total_bookings": "secret",
        "total_revenue_amount": "secret",
    }


def test_both_secret_channels_make_the_block_secret():
    assert booking(True, True)["secret_status"] == "secret"


def test_no_secret_has_no_status():
    block = booking(False, False)
    assert "field_status" not in block
    assert "secret_status" not in block


def test_coverage_series_are_keyed_by_milestone_age():
    rows = [
        {
            "milestone_age": age,
            "age_label": f"{age - 1} ans",
            "partition_month": month,
            "coverage_rate": rate,
        }
        for age, month, rate in [
            (18, dt.date(2026, 11, 1), 40.5),
            (19, dt.date(2026, 11, 1), 81.2),
        ]
    ]
    block = blocks.beneficiary_coverage(rows)
    assert [(s["code"], s["label"]) for s in block["series"]] == [
        ("19", "18 ans"),
        ("18", "17 ans"),
    ]


def test_amount_series_keep_quarters_without_data_as_null():
    rows = [
        {
            "period": "2026-Q2",
            "avg_deposit_amount_at_expiration": 300,
            "avg_actual_amount_spent_at_expiration": 250,
        },
        {
            "period": "2026-Q3",
            "avg_deposit_amount_at_expiration": None,
            "avg_actual_amount_spent_at_expiration": None,
        },
    ]
    deposit = blocks.diversity_amount(rows)["series"][0]
    assert deposit["points"] == [["2026-Q2", 300], ["2026-Q3", None]]
    assert deposit["last_value"] is None


def test_amount_block_without_any_value_is_not_available():
    rows = [
        {
            "period": "2026-Q3",
            "avg_deposit_amount_at_expiration": None,
            "avg_actual_amount_spent_at_expiration": None,
        }
    ]
    assert blocks.diversity_amount(rows) == {"secret_status": "not_available"}
