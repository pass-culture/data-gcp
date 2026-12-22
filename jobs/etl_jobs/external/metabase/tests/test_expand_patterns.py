"""Tests for wildcard pattern expansion in table migration.

Ensures that patterns like "schema.*" are properly expanded to concrete
table entries using the Metabase table catalog.
"""

from api.models import TablesToMigrate
from main import _expand_patterns_to_tables


class TestExpandPatternsToTables:
    """Test wildcard pattern expansion."""

    def test_expands_simple_pattern_to_all_tables_in_schema(self) -> None:
        """Pattern 'raw_prod.*' expands to all tables in raw_prod schema."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "raw_prod.*": {
                    "target_table": None,
                    "columns_to_migrate": {"old_col": "new_col"},
                    "target_project": None,
                }
            }
        )
        table_catalog = {
            "raw_prod": [
                {"name": "table1", "id": 1},
                {"name": "table2", "id": 2},
                {"name": "table3", "id": 3},
            ]
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        assert len(result) == 3
        assert "raw_prod.table1" in result
        assert "raw_prod.table2" in result
        assert "raw_prod.table3" in result
        # Verify columns_to_migrate is copied
        assert result["raw_prod.table1"]["columns_to_migrate"] == {"old_col": "new_col"}
        assert result["raw_prod.table2"]["columns_to_migrate"] == {"old_col": "new_col"}
        assert result["raw_prod.table3"]["columns_to_migrate"] == {"old_col": "new_col"}

    def test_expands_pattern_with_project_migration(self) -> None:
        """Pattern with target_project is properly expanded."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "raw_prod.*": {
                    "target_table": "raw_prd.{table}",
                    "columns_to_migrate": None,
                    "target_project": "pc-data-prd",
                }
            }
        )
        table_catalog = {
            "raw_prod": [
                {"name": "users", "id": 1},
                {"name": "offers", "id": 2},
            ]
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        assert len(result) == 2
        assert result["raw_prod.users"]["target_project"] == "pc-data-prd"
        assert result["raw_prod.offers"]["target_project"] == "pc-data-prd"
        assert result["raw_prod.users"]["target_table"] == "raw_prd.users"
        assert result["raw_prod.offers"]["target_table"] == "raw_prd.offers"

    def test_keeps_concrete_entries_unchanged(self) -> None:
        """Concrete table entries (non-patterns) pass through unchanged."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "schema1.table1": {
                    "target_table": "schema2.table1",
                    "columns_to_migrate": {"col_a": "col_b"},
                    "target_project": None,
                }
            }
        )
        table_catalog = {
            "schema1": [{"name": "table1", "id": 1}],
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        assert len(result) == 1
        assert result["schema1.table1"]["target_table"] == "schema2.table1"
        assert result["schema1.table1"]["columns_to_migrate"] == {"col_a": "col_b"}

    def test_mixes_patterns_and_concrete_entries(self) -> None:
        """Configuration with both patterns and concrete entries is handled."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "raw_prod.*": {
                    "target_table": None,
                    "columns_to_migrate": {"legacy": "new"},
                    "target_project": None,
                },
                "refined.specific_table": {
                    "target_table": "new_refined.specific_table",
                    "columns_to_migrate": None,
                    "target_project": None,
                },
            }
        )
        table_catalog = {
            "raw_prod": [
                {"name": "table1", "id": 1},
                {"name": "table2", "id": 2},
            ],
            "refined": [{"name": "specific_table", "id": 10}],
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        # Pattern expands to 2, concrete entry stays as 1
        assert len(result) == 3
        assert "raw_prod.table1" in result
        assert "raw_prod.table2" in result
        assert "refined.specific_table" in result
        assert result["refined.specific_table"]["target_table"] == "new_refined.specific_table"

    def test_ignores_pattern_when_schema_not_in_catalog(self) -> None:
        """Pattern for missing schema is skipped (logs warning)."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "nonexistent_schema.*": {
                    "target_table": None,
                    "columns_to_migrate": {"col": "col"},
                    "target_project": None,
                }
            }
        )
        table_catalog = {
            "some_other_schema": [{"name": "table1", "id": 1}],
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        # Pattern should be skipped (no entries created)
        assert len(result) == 0

    def test_empty_schema_produces_no_entries(self) -> None:
        """Pattern for schema with no tables produces no entries."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "empty_schema.*": {
                    "target_table": "new_schema.dummy",  # Required field
                    "columns_to_migrate": None,
                    "target_project": None,
                }
            }
        )
        table_catalog = {
            "empty_schema": [],  # No tables in this schema
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        # No entries should be created for empty schema
        assert len(result) == 0

    def test_pattern_with_placeholder_replacement(self) -> None:
        """Pattern can include {table} placeholder for custom naming."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "raw_prod.*": {
                    "target_table": "new_raw.{table}_v2",  # {table} gets replaced
                    "columns_to_migrate": None,
                    "target_project": None,
                }
            }
        )
        table_catalog = {
            "raw_prod": [
                {"name": "users", "id": 1},
                {"name": "offers", "id": 2},
            ]
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        assert len(result) == 2
        assert result["raw_prod.users"]["target_table"] == "new_raw.users_v2"
        assert result["raw_prod.offers"]["target_table"] == "new_raw.offers_v2"

    def test_pattern_without_placeholder_keeps_target_table_as_is(self) -> None:
        """Pattern without {table} keeps target_table unchanged for all expanded entries."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "raw_prod.*": {
                    "target_table": "warehouse.consolidated_table",  # No {table}
                    "columns_to_migrate": None,
                    "target_project": None,
                }
            }
        )
        table_catalog = {
            "raw_prod": [
                {"name": "users", "id": 1},
                {"name": "offers", "id": 2},
            ]
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        # Both entries should use the same target_table
        assert len(result) == 2
        assert result["raw_prod.users"]["target_table"] == "warehouse.consolidated_table"
        assert result["raw_prod.offers"]["target_table"] == "warehouse.consolidated_table"

    def test_pattern_with_project_and_placeholder(self) -> None:
        """Pattern with both project migration and table placeholder."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "raw_prod.*": {
                    "target_table": "raw_prd.{table}",
                    "columns_to_migrate": {"legacy_col": "new_col"},
                    "target_project": "pc-data-prd",
                }
            }
        )
        table_catalog = {
            "raw_prod": [
                {"name": "venue", "id": 1},
                {"name": "booking", "id": 2},
            ]
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        assert len(result) == 2
        assert result["raw_prod.venue"]["target_table"] == "raw_prd.venue"
        assert result["raw_prod.venue"]["target_project"] == "pc-data-prd"
        assert result["raw_prod.booking"]["target_table"] == "raw_prd.booking"
        assert result["raw_prod.booking"]["target_project"] == "pc-data-prd"
        # Columns should be preserved
        assert result["raw_prod.venue"]["columns_to_migrate"] == {"legacy_col": "new_col"}

    def test_multiple_patterns_expansion(self) -> None:
        """Multiple patterns in same config are all expanded correctly."""
        # Given
        tables_config = TablesToMigrate(
            root={
                "schema1.*": {
                    "target_table": "new_schema1.{table}",
                    "columns_to_migrate": {"col1": "col1"},
                    "target_project": None,
                },
                "schema2.*": {
                    "target_table": "new_schema2.consolidated",
                    "columns_to_migrate": None,
                    "target_project": None,
                },
            }
        )
        table_catalog = {
            "schema1": [
                {"name": "table_a", "id": 1},
                {"name": "table_b", "id": 2},
            ],
            "schema2": [
                {"name": "table_x", "id": 10},
            ],
        }

        # When
        result = _expand_patterns_to_tables(tables_config, table_catalog)

        # Then
        # schema1.* -> 2 entries, schema2.* -> 1 entry
        assert len(result) == 3
        assert "schema1.table_a" in result
        assert "schema1.table_b" in result
        assert "schema2.table_x" in result
        assert result["schema2.table_x"]["target_table"] == "new_schema2.consolidated"
        assert result["schema1.table_a"]["target_table"] == "new_schema1.table_a"
