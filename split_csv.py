"""
CSV File Splitter Utility

Splits a large CSV file into smaller chunks for easier processing.
"""

import argparse
import os
import sys
from typing import Optional

import pandas as pd


def split_large_csv(file_path: str, output_path: str, num_files: int) -> None:
    """
    Split a large CSV file into multiple smaller files.

    Args:
        file_path: Path to the input CSV file
        output_path: Directory where output files will be saved
        num_files: Number of files to split the CSV into

    Raises:
        FileNotFoundError: If the input file doesn't exist
        ValueError: If num_files is less than 1
        OSError: If output directory cannot be created
    """
    if num_files < 1:
        raise ValueError("num_files must be at least 1")

    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Input file not found: {file_path}")

    # Create output directory if it doesn't exist
    os.makedirs(output_path, exist_ok=True)

    # Read the CSV file
    print(f"Reading {file_path}...")
    df = pd.read_csv(file_path)
    total_rows = len(df)
    print(f"Total rows: {total_rows}")

    # Calculate chunk size
    chunk_size = total_rows // num_files

    # Ensure we don't lose any rows due to integer division
    for i in range(num_files):
        start_idx = i * chunk_size
        # Last chunk gets all remaining rows
        end_idx = (i + 1) * chunk_size if i < num_files - 1 else total_rows

        output_file = f'{output_path}/output_{i+1}.csv'
        df[start_idx:end_idx].to_csv(output_file, index=False)
        print(f"Created: {output_file} ({end_idx - start_idx} rows)")

    print(f"\nSuccessfully split into {num_files} files in {output_path}")


def main() -> None:
    """Main function to handle command-line arguments."""
    parser = argparse.ArgumentParser(
        description='Split a large CSV file into smaller chunks.'
    )
    parser.add_argument('csv_file', type=str, help='Path to input CSV file')
    parser.add_argument('output_dir', type=str, help='Output directory for split files')
    parser.add_argument('num_files', type=int, help='Number of files to split into')

    args = parser.parse_args()

    try:
        split_large_csv(args.csv_file, args.output_dir, args.num_files)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
