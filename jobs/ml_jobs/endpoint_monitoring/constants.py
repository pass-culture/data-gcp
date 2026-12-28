import os

GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "passculture-data-ehp")
ENV_SHORT_NAME = os.environ.get("ENV_SHORT_NAME", "stg")
MODELS_RESULTS_TABLE_PATH = f"raw_{ENV_SHORT_NAME}.mlflow_training_results"
MODEL_BASE_PATH = "model"
API_ENDPOINT = "europe-west1-aiplatform.googleapis.com"
LOCATION = "europe-west1"
