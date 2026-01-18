#!/usr/bin/env python3
"""
Load raw IQFeed tick data from GCS to BigQuery
No preprocessing - loads CSVs as-is, then aggregates in BigQuery

Usage:
    # Load all files from GCS folder 62
    python3 load_raw_to_bigquery.py --file-id 62 --bucket prd-backfill-raw-data-001

    # Test with just a few symbols
    python3 load_raw_to_bigquery.py --file-id 62 --bucket prd-backfill-raw-data-001 --limit 5

This is the GCP equivalent of move_trades.py + trade_apis.py combined.
"""

import argparse
import time
from datetime import datetime

from google.cloud import bigquery, storage


class RawTickLoader:
    """Loads raw tick data from GCS to BigQuery with automatic schema detection"""

    def __init__(self, project_id="wa-equity-trading", dataset_id="equity_data"):
        self.client = bigquery.Client(project=project_id)
        self.storage_client = storage.Client(project=project_id)
        self.project_id = project_id
        self.dataset_id = dataset_id

    def ensure_dataset_exists(self):
        """Create dataset if it doesn't exist"""
        dataset_ref = f"{self.project_id}.{self.dataset_id}"

        try:
            self.client.get_dataset(dataset_ref)
            print(f"✓ Dataset exists: {dataset_ref}")
        except Exception:
            dataset = bigquery.Dataset(dataset_ref)
            dataset.location = "US"
            self.client.create_dataset(dataset)
            print(f"✓ Created dataset: {dataset_ref}")

    def create_raw_tick_table(self):
        """
        Create raw tick table with proper schema
        Columns from IQFeed: datetime,last,lastsize,totalsize,bid,ask,tickid,basis,market,cond
        """
        table_id = f"{self.project_id}.{self.dataset_id}.raw_tick"

        schema = [
            bigquery.SchemaField("symbol", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("file_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("datetime", "TIMESTAMP", mode="REQUIRED"),
            bigquery.SchemaField("last", "FLOAT64"),
            bigquery.SchemaField("lastsize", "INTEGER"),
            bigquery.SchemaField("totalsize", "INTEGER"),
            bigquery.SchemaField("bid", "FLOAT64"),
            bigquery.SchemaField("ask", "FLOAT64"),
            bigquery.SchemaField("tickid", "INTEGER"),
            bigquery.SchemaField("basis", "STRING"),
            bigquery.SchemaField("market", "INTEGER"),
            bigquery.SchemaField("cond", "STRING"),
            bigquery.SchemaField("ingestion_timestamp", "TIMESTAMP", mode="REQUIRED"),
        ]

        table = bigquery.Table(table_id, schema=schema)

        # Partition by day for performance
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field="datetime"
        )

        # Cluster by symbol and file_id for fast filtering
        table.clustering_fields = ["symbol", "file_id"]

        try:
            self.client.create_table(table)
            print(f"✓ Created table: {table_id}")
        except Exception as e:
            if "Already Exists" in str(e):
                print(f"✓ Table exists: {table_id}")
            else:
                raise

    def load_csv_to_bigquery(self, gcs_uri, file_id, symbol):
        """
        Load single CSV from GCS to BigQuery
        Adds symbol and file_id columns automatically
        """
        table_id = f"{self.project_id}.{self.dataset_id}.raw_tick"

        # Create temp table for this load
        temp_table_id = f"{table_id}_temp_{file_id}_{symbol}"

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            autodetect=True,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )

        # Load to temp table first
        load_job = self.client.load_table_from_uri(
            gcs_uri, temp_table_id, job_config=job_config
        )
        load_job.result()

        # Now insert into main table with added columns
        query = f"""
        INSERT INTO `{table_id}` 
        SELECT 
            '{symbol}' as symbol,
            '{file_id}' as file_id,
            TIMESTAMP(datetime, 'America/New_York') as datetime,
            last,
            lastsize,
            totalsize,
            bid,
            ask,
            tickid,
            basis,
            market,
            cond,
            CURRENT_TIMESTAMP() as ingestion_timestamp
        FROM `{temp_table_id}`
        """

        insert_job = self.client.query(query)
        insert_job.result()

        # Delete temp table
        self.client.delete_table(temp_table_id, not_found_ok=True)

        return load_job.output_rows

    def process_file_id(self, file_id, bucket_name, symbols_filter=None, limit=None):
        """
        Load all CSV files from GCS folder

        Args:
            file_id: Folder name in GCS (e.g., "62")
            bucket_name: GCS bucket name
            symbols_filter: List of symbols to load (None = all)
            limit: Max number of files to load (for testing)
        """
        print(f"\n{'=' * 70}")
        print(f"Loading Raw Tick Data from GCS to BigQuery")
        print(f"{'=' * 70}")
        print(f"File ID: {file_id}")
        print(f"GCS: gs://{bucket_name}/{file_id}/")
        print(f"Target: {self.project_id}.{self.dataset_id}.raw_tick")
        print(f"{'=' * 70}\n")

        # List all CSV files in the folder
        bucket = self.storage_client.bucket(bucket_name)
        blobs = list(bucket.list_blobs(prefix=f"{file_id}/"))
        csv_blobs = [b for b in blobs if b.name.endswith(".csv")]

        if not csv_blobs:
            print(f"✗ No CSV files found in gs://{bucket_name}/{file_id}/")
            return

        print(f"Found {len(csv_blobs)} CSV files")

        # Filter by symbols if specified
        if symbols_filter:
            symbols_set = set(s.upper() for s in symbols_filter)
            csv_blobs = [
                b
                for b in csv_blobs
                if b.name.split("/")[-1].replace(".csv", "").upper() in symbols_set
            ]
            print(f"Filtered to {len(csv_blobs)} symbols")

        # Limit number of files for testing
        if limit:
            csv_blobs = csv_blobs[:limit]
            print(f"Limited to {limit} files for testing")

        print()

        start_time = time.time()
        success_count = 0
        failed_count = 0
        total_rows = 0

        for i, blob in enumerate(csv_blobs, 1):
            filename = blob.name.split("/")[-1]
            symbol = filename.replace(".csv", "").upper()
            gcs_path = f"gs://{bucket_name}/{blob.name}"

            print(f"[{i}/{len(csv_blobs)}] {symbol:<8} ", end="", flush=True)

            try:
                num_rows = self.load_csv_to_bigquery(gcs_path, file_id, symbol)
                print(f"✓ {num_rows:>10,} rows")
                success_count += 1
                total_rows += num_rows

            except Exception as e:
                error_msg = str(e)[:100]
                print(f"✗ {error_msg}")
                failed_count += 1

        elapsed = time.time() - start_time

        print(f"\n{'=' * 70}")
        print(f"✓ Completed in {elapsed:.1f} seconds")
        print(f"✓ Success: {success_count:,} files | Failed: {failed_count:,} files")
        print(f"✓ Total rows: {total_rows:,}")
        print(f"{'=' * 70}\n")

    def create_aggregated_view(self):
        """
        Create 1-second aggregated view/table
        This is the GCP equivalent of convert_tick_to_sec()
        """
        view_id = f"{self.project_id}.{self.dataset_id}.tick_1sec"

        query = f"""
        CREATE OR REPLACE TABLE `{view_id}`
        PARTITION BY DATE(datetime)
        CLUSTER BY symbol, file_id
        AS
        SELECT 
            symbol,
            file_id,
            TIMESTAMP_TRUNC(datetime, SECOND) as datetime,
            MIN(last) as last_min,
            MAX(last) as last_max,
            MIN(bid) as bid_min,
            MAX(bid) as bid_max,
            MIN(ask) as ask_min,
            MAX(ask) as ask_max,
            SUM(lastsize) as volume,
            COUNT(*) as num_ticks
        FROM `{self.project_id}.{self.dataset_id}.raw_tick`
        GROUP BY symbol, file_id, TIMESTAMP_TRUNC(datetime, SECOND)
        ORDER BY symbol, datetime
        """

        print(f"\n{'=' * 70}")
        print("Creating 1-second aggregated table (this may take a few minutes)...")
        print(f"{'=' * 70}\n")

        start = time.time()
        job = self.client.query(query)
        job.result()
        elapsed = time.time() - start

        # Get row count
        count_query = f"SELECT COUNT(*) as cnt FROM `{view_id}`"
        result = list(self.client.query(count_query).result())[0]

        print(f"✓ Created: {view_id}")
        print(f"✓ Rows: {result['cnt']:,}")
        print(f"✓ Time: {elapsed:.1f} seconds")
        print(f"\n{'=' * 70}\n")


def main():
    parser = argparse.ArgumentParser(
        description="Load raw IQFeed tick data from GCS to BigQuery (GCP equivalent of move_trades.py + trade_apis.py)"
    )
    parser.add_argument(
        "--file-id", "-f", required=True, help='File ID / GCS folder name (e.g., "62")'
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
    parser.add_argument(
        "--limit", "-l", type=int, help="Limit number of files to load (for testing)"
    )
    parser.add_argument(
        "--aggregate",
        action="store_true",
        help="After loading, create 1-second aggregated table",
    )

    args = parser.parse_args()

    # Parse symbols filter
    symbols_filter = None
    if args.symbols:
        symbols_filter = [s.strip().upper() for s in args.symbols.split(",")]

    # Initialize loader
    loader = RawTickLoader(project_id=args.project, dataset_id=args.dataset)

    # Setup tables
    loader.ensure_dataset_exists()
    loader.create_raw_tick_table()

    # Load data
    loader.process_file_id(
        file_id=args.file_id,
        bucket_name=args.bucket,
        symbols_filter=symbols_filter,
        limit=args.limit,
    )

    # Optionally create aggregated table
    if args.aggregate:
        loader.create_aggregated_view()


if __name__ == "__main__":
    main()
