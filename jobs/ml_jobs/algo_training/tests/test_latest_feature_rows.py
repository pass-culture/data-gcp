import pandas as pd

from two_towers_model.train import latest_feature_rows


def test_keeps_most_recent_features_per_id():
    data = pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u2", "u1"],
            "booking_cnt": [1, 3, 0, 2],
            "event_date": pd.to_datetime(
                ["2026-01-01", "2026-03-01", "2026-02-01", "2026-02-01"]
            ),
        }
    )

    result = latest_feature_rows(data, ["user_id", "booking_cnt"], key="user_id")

    assert sorted(zip(result["user_id"], result["booking_cnt"])) == [
        ("u1", 3),
        ("u2", 0),
    ]
    assert list(result.columns) == ["user_id", "booking_cnt"]


def test_without_event_date_keeps_first_row():
    data = pd.DataFrame({"item_id": ["a", "a", "b"], "price": [10, 12, 5]})

    result = latest_feature_rows(data, ["item_id", "price"], key="item_id")

    assert result.to_dict("list") == {"item_id": ["a", "b"], "price": [10, 5]}
