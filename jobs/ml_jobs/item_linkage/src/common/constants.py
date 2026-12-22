"""Infrastructure constants shared by every domain: environment, MLflow, I/O."""

import os
from datetime import datetime

# GCP
GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "passculture-data-ehp")
ENV_SHORT_NAME = os.environ.get("ENV_SHORT_NAME", "dev")

# MLflow
SA_ACCOUNT = f"algo-training-{ENV_SHORT_NAME}@{GCP_PROJECT_ID}.iam.gserviceaccount.com"
MLFLOW_URI = (
    "https://mlflow.passculture.team/"
    if ENV_SHORT_NAME == "prod"
    else "https://mlflow.staging.passculture.team/"
)
EXPERIMENT_NAME = f"item_linkage_v2.0_{ENV_SHORT_NAME}"
RUN_NAME = f"run_{datetime.today().strftime('%Y-%m-%d')}"
MLFLOW_RUN_ID_FILENAME = "mlflow_run_id"

# I/O
PARQUET_BATCH_SIZE = 100_000

# Offer-name embeddings, written by preprocessing and indexed by matching.
MODEL_TYPE = {
    "n_dim": 128,
    "type": "semantic",
}
