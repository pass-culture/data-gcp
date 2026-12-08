import json

import numpy as np
import pandas as pd

from two_towers_model import preprocess as preprocess_module

CONFIG = {
    "user_embedding_layers": {
        "user_id": {"type": "string", "embedding_size": 2},
        "booking_cnt": {"type": "int", "embedding_size": 1},
    },
    "item_embedding_layers": {
        "item_id": {"type": "string", "embedding_size": 2},
        "item_vector": {"type": "vector", "embedding_size": 2, "input_dim": 2},
    },
}


def test_preprocess_file_by_file(tmp_path, monkeypatch):
    storage = tmp_path / "storage"
    (storage / "raw").mkdir(parents=True)
    (storage / "clean").mkdir()
    configs = tmp_path / "model" / "configs"
    configs.mkdir(parents=True)
    (configs / "test.json").write_text(json.dumps(CONFIG))
    files = []
    for index, (users, booking) in enumerate(
        [(["u1", None], [1.0, None]), (["u3"], [3.0])]
    ):
        path = storage / "raw" / f"data-{index}.parquet"
        pd.DataFrame(
            {
                "user_id": users,
                "booking_cnt": booking,
                "item_id": ["a"] * len(users),
                "item_vector": [[1.0, 2.0]] + [[]] * (len(users) - 1),
                "item_descriptions": ["long unused text"] * len(users),
                "event_date": pd.to_datetime(["2026-01-01"] * len(users)),
            }
        ).to_parquet(path)
        files.append(str(path))

    read_columns = []
    original_read = preprocess_module.read_parquet
    monkeypatch.setattr(preprocess_module, "STORAGE_PATH", str(storage))
    monkeypatch.setattr(preprocess_module, "MODEL_DIR", str(tmp_path / "model"))
    monkeypatch.setattr(preprocess_module, "CONFIGS_PATH", "configs")
    monkeypatch.setattr(
        preprocess_module, "list_parquet_files", lambda path, table: files
    )
    monkeypatch.setattr(
        preprocess_module,
        "read_parquet",
        lambda file, columns=None: read_columns.append(columns)
        or original_read(file, columns=columns),
    )

    preprocess_module.preprocess(
        config_file_name="test",
        input_dataframe_file_name="raw",
        output_dataframe_file_name="clean",
        max_workers=2,
        tower="both",
    )

    # unused columns are never read
    assert all("item_descriptions" not in columns for columns in read_columns)
    outputs = sorted((storage / "clean").glob("*.parquet"))
    assert [p.name for p in outputs] == ["data-00000.parquet", "data-00001.parquet"]
    out = pd.concat([pd.read_parquet(p) for p in outputs], ignore_index=True)
    assert out["user_id"].tolist() == ["u1", "none", "u3"]
    assert out["booking_cnt"].tolist() == [1, 0, 3]
    vectors = np.stack(out["item_vector"].to_numpy())
    assert vectors.dtype == np.float32
    np.testing.assert_allclose(vectors, [[1, 2], [0, 0], [1, 2]])
    assert "event_date" in out.columns
