# Table: Movies Metadata Embedding

The `ml_semantic_embedding__movies_metadata` table contains the final embeddings of movie items' metadata. The column `mlflow_run_id` links to the run_id on MLflow where we logged all information about the embedding prompt, features and preprocessing. The column `embedding_model` contains the embedding model used to embed the items.

The table is incrementally merged on `item_id`: only items whose `content_hash` changed are re-embedded, so existing embeddings are preserved across runs.

## Table description

| name                      | data_type | description                                                                                                                                                                                                                                               |
| ------------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| item_id                   |           | Identifier of the work (item) the offer belongs to, used internally by the data science team; several offers of the same book or film share an item_id, and so do all the offers of the same event series (e.g. the dates of a tour in different cities). |
| content_hash              |           | Hash of item's metadata.                                                                                                                                                                                                                                  |
| movies_metadata_embedding |           | Embedding of the movie item's metadata.                                                                                                                                                                                                                   |
| mlflow_run_id             |           | Model mlflow run id.                                                                                                                                                                                                                                      |
| embedding_model           |           | Name of the model used to generate the embedding.                                                                                                                                                                                                         |
| embedding_date            |           | Date at which the embedding was generated.                                                                                                                                                                                                                |
