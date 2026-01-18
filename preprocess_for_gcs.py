#!/usr/bin/env python3
"""
Preprocess IQFeed tick data for GCS/BigQuery upload
Converts tick-level data to 1-second aggregated intervals

Usage:
    python3 preprocess_for_gcs.py --input data-20260110 --output data-20260110-1sec

This reduces file sizes by ~90% while preserving all necessary price action data.
"""

import argparse
import os
from datetime import datetime
from pathlib import Path

import pandas as pd


def convert_tick_to_sec(input_csv_path, output_csv_path):
    """
    Convert tick data to 1-second aggregated intervals

    Input columns: datetime, last, lastsize, totalsize, bid, ask, tickid, basis, market, cond
    Output columns: datetime, last_min, last_max, bid_min, bid_max, ask_min, ask_max, num_ticks
    """
    print(f"Processing: {input_csv_path.name}")

    # Read CSV
    df = pd.read_csv(input_csv_path)

    if df.empty:
        print(f"  ⚠️  Empty file, skipping")
        return

    # Convert datetime to Eastern Time and round to 1 second
    df["datetime"] = (
        pd.to_datetime(df["datetime"]).dt.tz_localize("America/New_York").dt.round("1s")
    )

    # Aggregate by second - get min/max for price columns
    aggregated = (
        df.groupby("datetime")
        .agg(
            {
                "last": ["min", "max"],
                "bid": ["min", "max"],
                "ask": ["min", "max"],
                "lastsize": "sum",  # Total volume traded in that second
            }
        )
        .reset_index()
    )

    # Flatten column names
    aggregated.columns = [
        "datetime",
        "last_min",
        "last_max",
        "bid_min",
        "bid_max",
        "ask_min",
        "ask_max",
        "volume",
    ]

    # Add symbol column (extract from filename)
    symbol = input_csv_path.stem.upper()  # Remove .csv extension
    aggregated.insert(0, "symbol", symbol)

    # Convert datetime to string format for BigQuery compatibility
    aggregated["datetime"] = aggregated["datetime"].dt.strftime("%Y-%m-%d %H:%M:%S")

    # Save to CSV
    aggregated.to_csv(output_csv_path, index=False)

    # Calculate reduction
    reduction = (1 - len(aggregated) / len(df)) * 100
    print(
        f"  ✓ {len(df):,} ticks → {len(aggregated):,} seconds ({reduction:.1f}% reduction)"
    )


def process_directory(input_dir, output_dir):
    """
    Process all CSV files in input directory
    """
    input_path = Path(input_dir)
    output_path = Path(output_dir)

    # Create output directory
    output_path.mkdir(parents=True, exist_ok=True)

    # Get all CSV files
    csv_files = list(input_path.glob("*.csv"))

    if not csv_files:
        print(f"No CSV files found in {input_dir}")
        return

    print(f"Found {len(csv_files)} CSV files to process\n")

    start_time = datetime.now()

    for i, csv_file in enumerate(csv_files, 1):
        output_csv = output_path / csv_file.name

        try:
            print(f"[{i}/{len(csv_files)}] ", end="")
            convert_tick_to_sec(csv_file, output_csv)
        except Exception as e:
            print(f"  ✗ Error: {e}")
            continue

    elapsed = datetime.now() - start_time
    print(f"\n✓ Completed in {elapsed.total_seconds():.1f} seconds")
    print(f"✓ Output saved to: {output_path}")


def main():
    parser = argparse.ArgumentParser(
        description="Preprocess IQFeed tick data to 1-second intervals for GCS/BigQuery"
    )
    parser.add_argument(
        "--input", "-i", required=True, help="Input directory containing tick CSV files"
    )
    parser.add_argument(
        "--output",
        "-o",
        required=True,
        help="Output directory for aggregated CSV files",
    )

    args = parser.parse_args()

    process_directory(args.input, args.output)


if __name__ == "__main__":
    main()
