#!/usr/bin/env python3
"""
Load preprocessed tick data from GCS to BigQuery
Manages file tracking metadata similar to move_trades.py workflow

Usage:
    # Load all files from GCS folder
    python3 load_to_bigquery.py --file-id 62 --bucket prd-backfill-raw-data-001

    # Load specific symbols only
    python3 load_to_bigquery.py --file-id 62 --bucket prd-backfill-raw-data-001 --symbols AAPL,MSFT,GOOGL
"""

import argparse
import time
from datetime import datetime

from google.cloud import bigquery, storage


class BigQueryLoader:
    """Handles loading CSV data from GCS to BigQuery with status tracking"""

    def __init__(self, project_id="wa-equity-trading", dataset_id="equity_data"):
        self.client = bigquery.Client(project=project_id)
        self.storage_client = storage.Client(project=project_id)
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.metadata_table = f"{project_id}.{dataset_id}.file_tracking_metadata"

    def ensure_metadata_table_exists(self):
        """Create metadata tracking table if it doesn't exist"""
        schema = [
            bigquery.SchemaField("file_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("symbol", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("gcs_path", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("target_table", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("status_code", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("num_rows", "INTEGER"),
            bigquery.SchemaField("file_size_bytes", "INTEGER"),
            bigquery.SchemaField("created_timestamp", "TIMESTAMP"),
            bigquery.SchemaField("processed_timestamp", "TIMESTAMP"),
            bigquery.SchemaField("error_message", "STRING"),
        ]

        table_ref = bigquery.Table(self.metadata_table, schema=schema)
        table_ref.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field="created_timestamp"
        )

        try:
            self.client.create_table(table_ref)
            print(f"✓ Created metadata table: {self.metadata_table}")
        except Exception as e:
            if "Already Exists" in str(e):
                print(f"✓ Metadata table exists: {self.metadata_table}")
            else:
                raise

    def get_files_by_status(self, status_code):
        """
        Get files with specific status code
        Similar to: temporary_holder_status(status_code)

        Status Codes:
            0: Ready to Load
            1: Loaded to BigQuery
            2: Processed/Transformed
            3: Analysis in Progress
            4: Analysis Complete
            5: Uploaded to Final Table
            6: Archived
        """
        query = f"""
        SELECT 
            file_id,
            symbol,
            gcs_path,
            target_table,
            status_code,
            num_rows
        FROM `{self.metadata_table}`
        WHERE status_code = {status_code}
        ORDER BY symbol
        """

        return self.client.query(query).to_dataframe()

    def register_file(self, file_id, symbol, gcs_path, target_table):
        """Register a new file in metadata table with status_code = 0"""
        row = {
            "file_id": file_id,
            "symbol": symbol,
            "gcs_path": gcs_path,
            "target_table": target_table,
            "status_code": 0,
            "created_timestamp": datetime.utcnow().isoformat(),
        }

        errors = self.client.insert_rows_json(self.metadata_table, [row])
        if errors:
            print(f"  ✗ Error registering {symbol}: {errors}")

    def update_status(self, file_id, symbol, new_status, num_rows=None, error_msg=None):
        """Update file status code"""
        update_fields = (
            f"status_code = {new_status}, processed_timestamp = CURRENT_TIMESTAMP()"
        )

        if num_rows is not None:
            update_fields += f", num_rows = {num_rows}"

        if error_msg:
            update_fields += f", error_message = '{error_msg}'"

        query = f"""
        UPDATE `{self.metadata_table}`
        SET {update_fields}
        WHERE file_id = '{file_id}' AND symbol = '{symbol}'
        """

        self.client.query(query).result()

    def load_csv_to_bigquery(self, gcs_uri, target_table):
        """
        Load CSV from GCS to BigQuery table
        Similar to: copy_trades_to_backfill()
        """
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            autodetect=True,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
            time_partitioning=bigquery.TimePartitioning(
                type_=bigquery.TimePartitioningType.DAY, field="datetime"
            ),
            clustering_fields=["symbol"],
        )

        load_job = self.client.load_table_from_uri(
            gcs_uri, target_table, job_config=job_config
        )

        # Wait for load to complete
        load_job.result()

        # Get statistics
        return load_job.output_rows

    def process_file_id(self, file_id, bucket_name, symbols_filter=None):
        """
        Process all CSV files in a GCS folder (file_id)
        Similar to: main() in move_trades.py
        """
        print(f"\n{'=' * 60}")
        print(f"Processing File ID: {file_id}")
        print(f"GCS Bucket: {bucket_name}")
        print(f"{'=' * 60}\n")

        # List all CSV files in the folder
        bucket = self.storage_client.bucket(bucket_name)
        blobs = list(bucket.list_blobs(prefix=f"{file_id}/"))
        csv_blobs = [b for b in blobs if b.name.endswith(".csv")]

        if not csv_blobs:
            print(f"✗ No CSV files found in gs://{bucket_name}/{file_id}/")
            return

        print(f"Found {len(csv_blobs)} CSV files\n")

        # Filter by symbols if specified
        if symbols_filter:
            symbols_set = set(s.upper() for s in symbols_filter)
            csv_blobs = [
                b
                for b in csv_blobs
                if b.name.split("/")[-1].replace(".csv", "").upper() in symbols_set
            ]
            print(
                f"Filtered to {len(csv_blobs)} symbols: {', '.join(symbols_filter)}\n"
            )

        start_time = time.time()
        success_count = 0
        failed_count = 0

        for i, blob in enumerate(csv_blobs, 1):
            filename = blob.name.split("/")[-1]
            symbol = filename.replace(".csv", "").upper()
            gcs_path = f"gs://{bucket_name}/{blob.name}"
            target_table = f"{self.project_id}.{self.dataset_id}.tick_1sec"

            print(f"[{i}/{len(csv_blobs)}] {symbol}... ", end="", flush=True)

            try:
                # Register file with status 0 (ready to load)
                # In production, this would be done during file upload
                # self.register_file(file_id, symbol, gcs_path, target_table)

                # Load to BigQuery
                num_rows = self.load_csv_to_bigquery(gcs_path, target_table)

                # Update status to 1 (loaded)
                # self.update_status(file_id, symbol, new_status=1, num_rows=num_rows)

                print(f"✓ Loaded {num_rows:,} rows")
                success_count += 1

            except Exception as e:
                print(f"✗ Error: {str(e)[:80]}")
                # self.update_status(file_id, symbol, new_status=0, error_msg=str(e))
                failed_count += 1

        elapsed = time.time() - start_time

        print(f"\n{'=' * 60}")
        print(f"✓ Completed in {elapsed:.1f} seconds")
        print(f"✓ Success: {success_count} | Failed: {failed_count}")
        print(f"{'=' * 60}\n")


def main():
    parser = argparse.ArgumentParser(
        description="Load preprocessed tick data from GCS to BigQuery"
    )
    parser.add_argument(
        "--file-id", "-f", required=True, help='File ID (GCS folder name, e.g., "62")'
    )
    parser.add_argument(
        "--bucket",
        "-b",
        required=True,
        help='GCS bucket name (e.g., "prd-backfill-raw-data-001")',
    )
    parser.add_argument(
        "--project",
        "-p",
        default="wa-equity-trading",
        help="GCP project ID (default: wa-equity-trading)",
    )
    parser.add_argument(
        "--dataset",
        "-d",
        default="equity_data",
        help="BigQuery dataset ID (default: equity_data)",
    )
    parser.add_argument(
        "--symbols",
        "-s",
        help='Comma-separated list of symbols to load (e.g., "AAPL,MSFT,GOOGL")',
    )

    args = parser.parse_args()

    # Parse symbols filter
    symbols_filter = None
    if args.symbols:
        symbols_filter = [s.strip() for s in args.symbols.split(",")]

    # Initialize loader
    loader = BigQueryLoader(project_id=args.project, dataset_id=args.dataset)

    # Ensure metadata table exists (optional - only needed if tracking status)
    # loader.ensure_metadata_table_exists()

    # Process files
    loader.process_file_id(args.file_id, args.bucket, symbols_filter)


if __name__ == "__main__":
    main()
