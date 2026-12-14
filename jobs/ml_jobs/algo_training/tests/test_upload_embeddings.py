import os

################################  To use Keras 2 instead of 3  ################################
# See [TensorFlow + Keras 2 backwards compatibility section](https://keras.io/getting_started/)
os.environ["TF_USE_LEGACY_KERAS"] = "1"
###############################################################################################

import datetime
from unittest import mock

import pandas as pd
import pytest

from two_towers_model import upload_embeddings_to_bq


@pytest.fixture
def bq_client():
    with mock.patch.object(upload_embeddings_to_bq.bigquery, "Client") as client:
        yield client.return_value


def upload(**kwargs):
    upload_embeddings_to_bq.upload_embeddings_to_bigquery(
        field_str="item",
        dataset_id="ml_preproc_prod",
        train_date=datetime.datetime(2026, 12, 14),
        run_id="run",
        experiment_name="sandbox",
        run_name="core5-do02",
        ids_list=["a", "b"],
        embeddings_list=[[0.1, 0.2], [0.3, 0.4]],
        **kwargs,
    )


def loaded_table(bq_client):
    return bq_client.load_table_from_dataframe.call_args.args[1]


def test_default_writes_to_the_production_table(bq_client):
    upload()
    assert loaded_table(bq_client).endswith(
        ".ml_preproc_prod.two_tower_item_embedding_history"
    )


def test_suffix_writes_to_a_dedicated_table_and_parquet(bq_client, tmp_path):
    (tmp_path / "item").mkdir()  # local stand-in for GCS, which has no directories
    upload(table_suffix="_sandbox", gcs_output_path=str(tmp_path))

    assert loaded_table(bq_client).endswith(
        ".ml_preproc_prod.two_tower_item_embedding_history_sandbox"
    )
    written = pd.read_parquet(tmp_path / "item" / "data.parquet")
    assert written["item_id"].tolist() == ["a", "b"]
    assert written["mlflow_experiment_name"].unique().tolist() == ["sandbox"]
