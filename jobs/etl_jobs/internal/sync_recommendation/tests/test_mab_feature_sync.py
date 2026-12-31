import os
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

os.environ.setdefault("ENV_SHORT_NAME", "dev")

import mab_feature_sync as sync

CUTOFF = datetime(2026, 12, 30, tzinfo=timezone.utc)


def row(user_id="1"):
    result = dict.fromkeys(sync.COLUMNS)
    result.update(
        user_id=user_id,
        feature_as_of_timestamp=CUTOFF,
        two_tower_status="valid",
        two_tower_embedding=[1.0, 2.0],
        two_tower_embedding_dimension=2,
        semantic_status="missing",
        semantic_embedding_last_5=[],
        diversity_status="valid",
        diversity_state='{"category:book": 1.0}',
    )
    return result


def test_source_schema_detects_drift():
    fields = []
    for name, (kind, _) in sync.COLUMNS.items():
        fields.append(
            SimpleNamespace(
                name=name,
                field_type=kind.removesuffix("[]"),
                mode="REPEATED" if kind.endswith("[]") else "NULLABLE",
            )
        )
    sync.validate_source_schema(fields)
    fields[2].mode = "NULLABLE"
    with pytest.raises(ValueError, match="schema mismatch"):
        sync.validate_source_schema(fields)


def test_sync_uses_orchestrated_dbt_alias():
    bq = MagicMock()
    bq.client.get_table.return_value.schema = []
    storage = MagicMock()
    storage.extract_bucket_name_and_folder_path.return_value = ("bucket", "prefix")
    with (
        patch.object(sync, "ENV_SHORT_NAME", "stg"),
        patch.object(sync, "BigQueryService", return_value=bq),
        patch.object(sync, "StorageService", return_value=storage),
        pytest.raises(ValueError, match="schema mismatch"),
    ):
        sync.sync("test-project", "gs://bucket/prefix", CUTOFF.date(), "unused", 90)
    bq.client.get_table.assert_called_once_with(
        "test-project.ml_feat_stg.mab_user_features"
    )


def test_cli_rejects_production_before_accessing_secrets():
    with (
        patch.object(sync, "ENV_SHORT_NAME", "prod"),
        patch.object(sync, "access_secret_data") as secret,
        patch(
            "sys.argv",
            [
                "mab_feature_sync.py",
                "--bucket-path",
                "gs://bucket/prefix",
                "--date",
                "2026-12-30",
                "--warn-embedding-age-days",
                "90",
            ],
        ),
        pytest.raises(ValueError, match="restricted"),
    ):
        sync.main()
    secret.assert_not_called()


def test_vectors_and_json_are_preserved_and_missing_arrays_restored():
    values = dict(zip(sync.COLUMNS, sync.normalize_row(row(), CUTOFF)))
    assert values["two_tower_embedding"] == [1.0, 2.0]
    assert values["semantic_embedding_last_5"] is None
    assert values["diversity_state"].adapted == {"category:book": 1.0}


@pytest.mark.parametrize(
    "changes",
    [
        {"user_id": ""},
        {"feature_as_of_timestamp": datetime(2026, 12, 29, tzinfo=timezone.utc)},
        {"two_tower_embedding": [float("nan"), 2.0]},
        {"two_tower_status": "missing"},
        {"semantic_status": "valid", "semantic_embedding_last_5": [1.0]},
        {"diversity_state": "[]"},
        {"diversity_state": None},
    ],
)
def test_invalid_features_fail_closed(changes):
    with pytest.raises(ValueError):
        sync.normalize_row(row() | changes, CUTOFF)


@pytest.fixture
def postgres():
    dsn = os.environ.get("MAB_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("Set MAB_TEST_POSTGRES_DSN to an isolated local test database")
    import psycopg2

    conn = psycopg2.connect(dsn)
    with conn.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS public.mab_user_features")
    conn.commit()
    yield conn
    conn.rollback()
    with conn.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS public.mab_user_features")
    conn.commit()
    conn.close()


def test_atomic_publish_and_failures_preserve_snapshot(postgres):
    sync.publish(postgres, [[row()]], 1, CUTOFF, 90)
    with postgres.cursor() as cursor:
        cursor.execute(
            "SELECT user_id, two_tower_embedding, semantic_embedding_last_5, diversity_state "
            "FROM public.mab_user_features"
        )
        assert cursor.fetchall() == [("1", [1.0, 2.0], None, {"category:book": 1.0})]
    postgres.commit()

    for batches, count in (([[row("2")]], 2), ([[row("2"), row("2")]], 2), ([], 0)):
        with pytest.raises(Exception):
            sync.publish(postgres, batches, count, CUTOFF, 90)
        with postgres.cursor() as cursor:
            cursor.execute("SELECT user_id FROM public.mab_user_features")
            assert cursor.fetchall() == [("1",)]
        postgres.commit()

    with patch.object(sync, "execute_values", side_effect=RuntimeError("load failed")):
        with pytest.raises(RuntimeError, match="load failed"):
            sync.publish(postgres, [[row("3")]], 1, CUTOFF, 90)
    with postgres.cursor() as cursor:
        cursor.execute("""
            CREATE FUNCTION pg_temp.reject_mab_insert() RETURNS trigger AS $$
            BEGIN RAISE EXCEPTION 'injected publication failure'; END;
            $$ LANGUAGE plpgsql
        """)
        cursor.execute("""
            CREATE TRIGGER reject_mab_insert BEFORE INSERT ON public.mab_user_features
            FOR EACH ROW EXECUTE FUNCTION pg_temp.reject_mab_insert()
        """)
    postgres.commit()
    with pytest.raises(Exception, match="injected publication failure"):
        sync.publish(postgres, [[row("3")]], 1, CUTOFF, 90)
    with postgres.cursor() as cursor:
        cursor.execute("SELECT user_id FROM public.mab_user_features")
        assert cursor.fetchall() == [("1",)]
        cursor.execute("DROP TRIGGER reject_mab_insert ON public.mab_user_features")
    postgres.commit()
    sync.publish(postgres, [[row("4")]], 1, CUTOFF, 90)
    with postgres.cursor() as cursor:
        cursor.execute("SELECT user_id FROM public.mab_user_features")
        assert cursor.fetchall() == [("4",)]
    postgres.commit()
    with pytest.raises(ValueError, match="newer"):
        older = datetime(2026, 12, 29, tzinfo=timezone.utc)
        sync.publish(
            postgres, [[row("5") | {"feature_as_of_timestamp": older}]], 1, older, 90
        )


def test_existing_unowned_table_is_untouched(postgres):
    with postgres.cursor() as cursor:
        cursor.execute("CREATE TABLE public.mab_user_features (value text)")
        cursor.execute("INSERT INTO public.mab_user_features VALUES ('keep')")
    postgres.commit()
    with pytest.raises(ValueError, match="not owned"):
        sync.publish(postgres, [[row()]], 1, CUTOFF, 90)
    with postgres.cursor() as cursor:
        cursor.execute("SELECT value FROM public.mab_user_features")
        assert cursor.fetchall() == [("keep",)]


def test_export_import_roundtrip_and_missing_shard(postgres):
    fields = [
        SimpleNamespace(
            name=name,
            field_type=kind.removesuffix("[]"),
            mode="REPEATED" if kind.endswith("[]") else "NULLABLE",
        )
        for name, (kind, _) in sync.COLUMNS.items()
    ]
    arrow_types = {
        "STRING": pa.string(),
        "TIMESTAMP": pa.timestamp("us", tz="UTC"),
        "FLOAT64[]": pa.list_(pa.float64()),
        "INT64": pa.int64(),
        "DATE": pa.date32(),
        # JSON is explicitly serialized before the BigQuery Parquet export.
        "JSON": pa.string(),
    }
    schema = pa.schema(
        [(name, arrow_types[kind]) for name, (kind, _) in sync.COLUMNS.items()]
    )
    output = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist([row()], schema=schema), output)
    blob = MagicMock(name="shard")
    blob.name = "prefix/mab_features_id/part-000.parquet"
    blob.download_as_bytes.return_value = output.getvalue().to_pybytes()
    snapshot_fields = [
        SimpleNamespace(
            name=field.name,
            field_type="STRING"
            if field.name == "diversity_state"
            else field.field_type,
            mode=field.mode,
        )
        for field in fields
    ]
    bq = MagicMock()
    bq.client.get_table.side_effect = [
        SimpleNamespace(schema=fields),
        SimpleNamespace(schema=snapshot_fields, num_rows=1),
        SimpleNamespace(schema=fields),
        SimpleNamespace(schema=snapshot_fields, num_rows=2),
    ]
    storage = MagicMock()
    storage.extract_bucket_name_and_folder_path.return_value = ("bucket", "prefix")
    storage.client.bucket.return_value.list_blobs.return_value = [blob]

    class Connection:
        cursor = staticmethod(postgres.cursor)
        commit = staticmethod(postgres.commit)
        rollback = staticmethod(postgres.rollback)

        def close(self):
            pass

    cloudsql = MagicMock()
    cloudsql._get_connection.return_value = Connection()
    with (
        patch.object(sync, "BigQueryService", return_value=bq),
        patch.object(sync, "StorageService", return_value=storage),
        patch.object(sync, "CloudSQLService", return_value=cloudsql),
    ):
        sync.sync("test-project", "gs://bucket/prefix", CUTOFF.date(), "unused", 90)
        with pytest.raises(ValueError, match="Incomplete MAB snapshot"):
            sync.sync("test-project", "gs://bucket/prefix", CUTOFF.date(), "unused", 90)
    with postgres.cursor() as cursor:
        cursor.execute("SELECT user_id, diversity_state FROM public.mab_user_features")
        assert cursor.fetchall() == [("1", {"category:book": 1.0})]
    assert bq.export_data.call_count == 2
    assert bq.client.delete_table.call_count == 2
