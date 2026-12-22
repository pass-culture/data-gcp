"""Read and write parquet files on GCS."""

import io
from urllib.parse import urlparse

import gcsfs
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import storage
from loguru import logger
from tqdm import tqdm


def read_parquet_in_batches_gcs(gcs_path, batch_size):
    """
    Reads Parquet files in batches from a GCS (Google Cloud Storage) path.

    Args:
        gcs_path (str): The GCS path where the Parquet files are located.
        batch_size (int): The number of rows to yield in each batch.

    Yields:
        pandas.DataFrame: A batch of rows from the Parquet files.

    Raises:
        Exception: If there is an error reading the Parquet files.

    """
    try:
        # Create a GCS file system object
        fs = gcsfs.GCSFileSystem()

        # List all Parquet files in the directory
        file_list = fs.glob(gcs_path)

        for file_path in file_list:
            # Open the Parquet file from GCS
            with fs.open(file_path, "rb") as f:
                parquet_file = pq.ParquetFile(f)

                # Log total rows and row groups
                total_rows = parquet_file.metadata.num_rows
                num_row_groups = parquet_file.num_row_groups
                logger.info(
                    f"File: {file_path}, Total rows: {total_rows}, Number of row groups: {num_row_groups}"
                )

                # Iterate over row groups and yield batches
                for i in tqdm(range(num_row_groups)):
                    row_group = parquet_file.read_row_group(i).to_pandas()
                    start_row = 0
                    while start_row < len(row_group):
                        end_row = min(start_row + batch_size, len(row_group))
                        yield row_group.iloc[start_row:end_row]
                        start_row = end_row
    except Exception as e:
        logger.error(f"Failed to read Parquet files in batches: {e}")


def read_parquet_files_from_gcs_directory(gcs_directory_path, columns=None):
    """
    Reads and concatenates all Parquet files from a given GCS directory.

    Args:
        gcs_directory_path (str): The path to the GCS directory containing the Parquet files.
        columns (list): A list of column names to be read from the Parquet files.

    Returns:
        pandas.DataFrame: A DataFrame containing the combined data from all Parquet files.
    """

    # Create a GCS file system object
    fs = gcsfs.GCSFileSystem()

    # List all Parquet files in the directory
    file_list = fs.glob(f"{gcs_directory_path}/*.parquet")

    # Read and concatenate all Parquet files
    df_list = [pd.read_parquet(f"gs://{file}", columns=columns) for file in file_list]
    combined_df = pd.concat(df_list, ignore_index=True)

    return combined_df


def _parse_gcs_path(gcs_path: str) -> tuple[str, str]:
    """Parse the GCS path into bucket and blob."""
    if not gcs_path.startswith("gs://"):
        raise ValueError("Path must start with 'gs://'")
    parsed_url = urlparse(gcs_path)
    bucket_name = parsed_url.netloc
    blob_name = parsed_url.path.lstrip("/")
    return bucket_name, blob_name


def upload_parquet(dataframe: pd.DataFrame, gcs_path: str) -> None:
    """Upload a Pandas DataFrame as a Parquet file to the GCS path with a new filename."""
    bucket_name, blob_name = _parse_gcs_path(gcs_path)
    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    # Convert the DataFrame to a Parquet file in memory
    file_stream = io.BytesIO()
    table = pa.Table.from_pandas(dataframe)
    pq.write_table(table, file_stream)
    file_stream.seek(0)

    # Upload the in-memory Parquet file to GCS
    blob.upload_from_file(file_stream, content_type="application/octet-stream")
    print(f"DataFrame uploaded as Parquet file to gs://{bucket_name}/{blob_name}.")
