"""Pydantic v2 models for Metabase API responses.

Trimmed to only the models needed for card migration.
All models use extra="allow" for forward compatibility with new Metabase versions.

Since Metabase v0.57+, the API returns pMBQL (MBQL v5 / stages) format.
See docs/10-pmbql-reference.md for format details.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, RootModel, model_validator
from pydantic import Field as PydanticField


class DatasetQuery(BaseModel):
    """Top-level dataset_query in pMBQL format (Metabase v0.57+).

    pMBQL uses ``"lib/type": "mbql/query"`` at the top level and a
    ``stages`` list instead of the legacy ``type`` + ``native`` / ``query``
    structure.

    Stage types:
    - ``"mbql.stage/native"`` — contains ``"native"`` (SQL string) and
      optionally ``"template-tags"``.
    - ``"mbql.stage/mbql"`` — contains ``"source-table"``, ``"fields"``,
      ``"filter"``, etc.
    """

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    lib_type: str | None = PydanticField(default=None, alias="lib/type")
    database: int | None = None
    stages: list[dict[str, Any]] | None = None


class ResultMetadataColumn(BaseModel):
    """A single column in result_metadata."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    name: str | None = None
    display_name: str | None = None
    base_type: str | None = None
    field_ref: list[Any] | None = PydanticField(default=None, alias="field_ref")
    id: int | None = None


class Card(BaseModel):
    """A Metabase card (question/saved question)."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    id: int | None = None
    name: str | None = None
    description: str | None = None
    display: str | None = None
    dataset_query: DatasetQuery | None = None
    table_id: int | None = None
    visualization_settings: dict[str, Any] | None = None
    result_metadata: list[ResultMetadataColumn] | None = None
    collection_id: int | None = None
    archived: bool | None = None


class MetabaseField(BaseModel):
    """A field (column) in Metabase's metadata."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    id: int
    name: str
    display_name: str | None = None
    base_type: str | None = None
    semantic_type: str | None = None
    table_id: int | None = None


class Table(BaseModel):
    """A table in Metabase's metadata."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    id: int
    name: str
    schema_: str | None = PydanticField(default=None, alias="schema")
    db_id: int | None = None
    fields: list[MetabaseField] | None = None


class CardDependencyInfo(BaseModel):
    """A single card's dependency entry in the cache."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    card_name: str
    card_type: str
    card_owner: str
    collection_path_names: str
    collection_path_ids: str


class TableDependency(BaseModel):
    """All cards depending on a given table."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    id: int
    schema_: str = PydanticField(alias="schema")
    cards_using_table: dict[str, CardDependencyInfo]


class TableMigrationEntry(BaseModel):
    """A single table migration entry in tables-to-migrate.json.

    Both fields are optional individually, but at least one must be present
    (validated at model level).
    """

    model_config = ConfigDict(extra="forbid")

    target_table: str | None = None
    columns_to_migrate: dict[str, str] | None = None


class TablesToMigrate(RootModel[dict[str, TableMigrationEntry]]):
    """Root model for data/tables-to-migrate.json.

    Keys are "legacy_schema.legacy_table", values describe the migration.
    Validates:
    - Each key contains exactly one dot (schema.table format)
    - Each entry has at least one of target_table or columns_to_migrate
    - target_table (if present) contains exactly one dot (schema.table format)
    """

    @model_validator(mode="after")
    def validate_entries(self) -> TablesToMigrate:
        """Validate all entries in the migration configuration."""
        for key, entry in self.root.items():
            # Validate key format: schema.table
            if key.count(".") != 1:
                msg = f"Key '{key}' must have format 'schema.table' (exactly one dot)"
                raise ValueError(msg)

            # At least one field must be present
            if entry.target_table is None and entry.columns_to_migrate is None:
                msg = f"Entry '{key}' must have at least one of 'target_table' or 'columns_to_migrate'"
                raise ValueError(msg)

            # Validate target_table format if present (project.schema.table = table moved to another project)
            if entry.target_table is not None and entry.target_table.count(".") not in (1, 2):
                msg = (
                    f"Entry '{key}': target_table '{entry.target_table}' must have format 'schema.table' "
                    "or 'project.schema.table'"
                )
                raise ValueError(msg)

        return self

    def resolve_environment(self, env_short_name: str, new_env_short_name: str | None = None) -> TablesToMigrate:
        """Replace the ``{env}`` / ``{new_env}`` placeholders in keys and target tables.

        ``{env}`` is the suffix of the legacy datasets (``analytics_{env}.t``), ``{new_env}`` the suffix of
        the new pc-data projects (``pc-data-{new_env}.raw_{new_env}.t``). One file can then drive the
        staging run, then the production run.
        """

        def resolve(name: str) -> str:
            return name.replace("{new_env}", new_env_short_name or env_short_name).replace("{env}", env_short_name)

        return TablesToMigrate.model_validate(
            {
                resolve(key): {
                    "target_table": resolve(entry.target_table) if entry.target_table else None,
                    "columns_to_migrate": entry.columns_to_migrate,
                }
                for key, entry in self.root.items()
            }
        )
