from __future__ import annotations

from migration.card import _replace_with_other_project


def _rewrite(sql: str) -> str:
    return _replace_with_other_project(sql, "raw", "t", "pc-data-x", "raw", "t")


class TestBareTableQualifier:
    def test_follows_the_table_to_its_full_name(self) -> None:
        assert _rewrite("SELECT t.a, `t`.b FROM raw.t WHERE t.a > 0") == (
            "SELECT `pc-data-x.raw.t`.a, `pc-data-x.raw.t`.b FROM `pc-data-x.raw.t` WHERE `pc-data-x.raw.t`.a > 0"
        )

    def test_is_kept_when_it_is_a_declared_alias(self) -> None:
        for sql, expected in (
            ("SELECT t.a FROM raw.t t", "SELECT t.a FROM `pc-data-x.raw.t` t"),
            ("SELECT t.a FROM raw.t AS t", "SELECT t.a FROM `pc-data-x.raw.t` AS t"),
            (
                "WITH t AS (SELECT a FROM raw.t) SELECT t.a FROM t",
                "WITH t AS (SELECT a FROM `pc-data-x.raw.t`) SELECT t.a FROM t",
            ),
        ):
            assert _rewrite(sql) == expected

    def test_leaves_other_names_and_unrelated_queries_alone(self) -> None:
        assert (
            _rewrite("SELECT x.t, at.a FROM raw.t x, other.at") == "SELECT x.t, at.a FROM `pc-data-x.raw.t` x, other.at"
        )
        assert _rewrite("SELECT t.a FROM other.t") == "SELECT t.a FROM other.t"
