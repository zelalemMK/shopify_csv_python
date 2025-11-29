"""
Shopify CSV Converter with Parallel Image Upload

This script processes eCommerce product CSV files and converts them to Shopify format,
uploading product images to AWS S3 in parallel for improved performance.
"""

import time
import requests
from multiprocessing import Pool, cpu_count
import argparse
from typing import Tuple, Generator, Optional
import os
import sys

import pandas as pd
import boto3
from botocore.exceptions import ClientError

# Column indices - Constants for better code readability
COL_SKU = 0
COL_CATEGORY = 1
COL_DESCRIPTION = 2
COL_TITLE = 9
COL_PRICE = 12
COL_IMAGE_PATH = 22

# Default configuration
DEFAULT_BUCKET_NAME = "shopify-product-img-delete"
DEFAULT_OUTPUT_PATH = "./output"
DEFAULT_VENDOR = "East West"
DEFAULT_PRODUCT_CATEGORY = "4360"
CHUNK_SIZE = 2000

# use terminal input as csv file
parser = argparse.ArgumentParser(description='Process a CSV file and convert to Shopify format.')
parser.add_argument('csv_file', type=str, help='CSV file to process')
parser.add_argument('--bucket', type=str, default=DEFAULT_BUCKET_NAME, help='S3 bucket name')
parser.add_argument('--output', type=str, default=DEFAULT_OUTPUT_PATH, help='Output directory path')
args = parser.parse_args()
csv_file = args.csv_file

def create_bucket(s3: boto3.client, bucket_name: str, retries: int = 3, delay: int = 10) -> None:
    """
    Create an S3 bucket with retry logic.

    Args:
        s3: boto3 S3 client instance
        bucket_name: Name of the bucket to create
        retries: Number of retry attempts (default: 3)
        delay: Delay in seconds between retries (default: 10)

    Raises:
        Exception: If bucket creation fails after all retry attempts
        ClientError: For unexpected AWS errors
    """
    for attempt in range(retries):
        try:
            s3.create_bucket(Bucket=bucket_name)
            print(f'Successfully created bucket: {bucket_name}')
            return
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'OperationAborted':
                print(f'Bucket creation failed due to a conflicting operation. Retrying in {delay} seconds...')
                time.sleep(delay)
            elif error_code in ('BucketAlreadyOwnedByYou', 'BucketAlreadyExists'):
                print(f'Bucket {bucket_name} already exists. No action needed.')
                return
            else:
                raise e
    raise Exception(f'Bucket creation failed after {retries} attempts.')

def split_dataframe(df: pd.DataFrame, chunk_size: int = CHUNK_SIZE) -> Generator[pd.DataFrame, None, None]:
    """
    Split a DataFrame into smaller chunks.

    Args:
        df: DataFrame to split
        chunk_size: Number of rows per chunk (default: 2000)

    Yields:
        DataFrame chunks of the specified size
    """
    num_chunks = len(df) // chunk_size
    if len(df) % chunk_size:
        num_chunks += 1
    return (df[i*chunk_size:(i+1)*chunk_size] for i in range(num_chunks))

# Initialize S3 client
s3 = boto3.client('s3')
bucket_name = args.bucket


def upload_image(params: Tuple[str, str]) -> None:
    """
    Download an image from URL and upload to S3 bucket.

    Args:
        params: Tuple of (image_url, image_name)

    Raises:
        requests.RequestException: If image download fails
        ClientError: If S3 upload fails
    """
    url, img_name = params
    try:
        img_request = requests.get(url, stream=True, timeout=30)
        img_request.raise_for_status()
        img_object = img_request.raw
        img_data = img_object.read()
        s3.put_object(Bucket=bucket_name, Key=img_name, Body=img_data)
        print(f"Successfully uploaded: {img_name}")
    except requests.RequestException as e:
        print(f"Error downloading image {img_name} from {url}: {e}")
        raise
    except ClientError as e:
        print(f"Error uploading image {img_name} to S3: {e}")
        raise

def main() -> None:
    """
    Main function to process CSV and convert to Shopify format.

    Reads the input CSV, processes product data, uploads images to S3 in parallel,
    and generates Shopify-formatted CSV files.
    """
    # Load the input CSV file
    try:
        df = pd.read_csv(args.csv_file)
    except FileNotFoundError:
        print(f"Error: CSV file not found: {args.csv_file}")
        sys.exit(1)
    except pd.errors.EmptyDataError:
        print(f"Error: CSV file is empty: {args.csv_file}")
        sys.exit(1)

    row_count = len(df.index)

    # Create S3 bucket if it doesn't exist
    create_bucket(s3, bucket_name)

    # Initialize lists to store product data
    sku_list = []
    price_list = []
    title_list = []
    description_list = []
    vendor_list = []
    image_url_list = []
    category_list = []
    upload_args = []

    # Source and destination URL patterns
    source_url_base = "https://www.jrrshop.com/media/catalog/product"
    dest_url_base = f"https://{bucket_name}.s3.amazonaws.com/"

    # Process each row in the dataframe
    for i in range(row_count):
        # Update description with new S3 URL
        df.iloc[i, COL_DESCRIPTION] = df.iloc[i, COL_DESCRIPTION].replace(source_url_base, dest_url_base)

        # Extract product data using column constants
        category_list.append(df.iloc[i, COL_CATEGORY])
        description_list.append(df.iloc[i, COL_DESCRIPTION])
        sku_list.append(str(df.iloc[i, COL_SKU]))
        price_list.append(df.iloc[i, COL_PRICE])
        title_list.append(str(df.iloc[i, COL_TITLE]))
        vendor_list.append(DEFAULT_VENDOR)

        # Build image URLs
        image_path = str(df.iloc[i, COL_IMAGE_PATH])
        image_url = source_url_base + image_path
        image_url_list.append(image_url)

        # Prepare arguments for parallel image upload
        upload_args.append((image_url, image_path))

    # Upload images in parallel using multiprocessing
    print(f"Uploading {len(upload_args)} images using {cpu_count()} processes...")
    try:
        with Pool(processes=cpu_count()) as pool:
            pool.map(upload_image, upload_args)
        print("All images uploaded successfully!")
    except Exception as e:
        print(f"Error during image upload: {e}")
        sys.exit(1)

    # Create Shopify-formatted DataFrame
    output = pd.DataFrame({
        'Handle': sku_list,
        'Title': title_list,
        'Body (HTML)': description_list,
        'Vendor': vendor_list,
        'Product Category': [DEFAULT_PRODUCT_CATEGORY] * row_count,
        'Type': category_list,
        'Tags': [""] * row_count,
        'Published': ["TRUE"] * row_count,
        'Option1 Name': [""] * row_count,
        'Option1 Value': [""] * row_count,
        'Option2 Name': [""] * row_count,
        'Option2 Value': [""] * row_count,
        'Option3 Name': [""] * row_count,
        'Option3 Value': [""] * row_count,
        'Variant SKU': sku_list,
        'Variant Grams': [""] * row_count,
        'Variant Inventory Tracker': [""] * row_count,
        'Variant Inventory Qty': [""] * row_count,
        'Variant Inventory Policy': ["continue"] * row_count,
        'Variant Fulfillment Service': ["manual"] * row_count,
        'Variant Price': price_list,
        'Variant Compare At Price': [""] * row_count,
        'Variant Requires Shipping': ["FALSE"] * row_count,
        'Variant Taxable': ["TRUE"] * row_count,
        'Variant Barcode': [""] * row_count,
        'Image Src': image_url_list,
        'Image Position': [""] * row_count,
        'Image Alt Text': [""] * row_count,
        'Gift Card': ["FALSE"] * row_count,
        'SEO Title': [""] * row_count,
        'SEO Description': [""] * row_count,
        'Google Shopping / Google Product Category': [""] * row_count,
        'Google Shopping / Gender': [""] * row_count,
        'Google Shopping / Age Group': [""] * row_count,
        'Google Shopping / MPN': [""] * row_count,
        'Google Shopping / AdWords Grouping': [""] * row_count,
        'Google Shopping / AdWords Labels': [""] * row_count,
        'Google Shopping / Condition': [""] * row_count,
        'Google Shopping / Custom Product': [""] * row_count,
        'Google Shopping / Custom Label 0': [""] * row_count,
        'Google Shopping / Custom Label 1': [""] * row_count,
        'Google Shopping / Custom Label 2': [""] * row_count,
        'Google Shopping / Custom Label 3': [""] * row_count,
        'Google Shopping / Custom Label 4': [""] * row_count,
        'Variant Image': [""] * row_count,
        'Variant Weight Unit': [""] * row_count,
        'Variant Tax Code': [""] * row_count,
        'Cost per item': [""] * row_count,
        'Price / International': [""] * row_count,
        'Compare At Price / International': [""] * row_count,
        'Status': ["active"] * row_count,
    })

    # Create output directory if it doesn't exist
    output_path = args.output
    try:
        os.makedirs(output_path, exist_ok=True)
        print(f"Output directory: {output_path}")
    except OSError as e:
        print(f"Error creating output directory: {e}")
        sys.exit(1)

    # Split and save output files
    print(f"Splitting output into chunks of {CHUNK_SIZE} rows...")
    for i, chunk in enumerate(split_dataframe(output)):
        output_file = f'{output_path}/products_{i+1}.csv'
        chunk.to_csv(output_file, index=False)
        print(f"Created: {output_file}")

    # Verify output format matches Shopify template (if template exists)
    template_file = 'product_template.csv'
    first_output_file = f'{output_path}/products_1.csv'

    if os.path.exists(template_file):
        try:
            df_output = pd.read_csv(first_output_file)
            df_template = pd.read_csv(template_file)
            if df_output.columns.equals(df_template.columns):
                print("✓ Output format verified - ready for Shopify upload!")
            else:
                print("⚠ Warning: Output columns don't match product_template.csv")
                print(f"Missing columns: {set(df_template.columns) - set(df_output.columns)}")
                print(f"Extra columns: {set(df_output.columns) - set(df_template.columns)}")
        except Exception as e:
            print(f"Warning: Could not verify output format: {e}")
    else:
        print(f"Note: {template_file} not found - skipping format verification")

    print(f"\nProcessing complete! Generated {i+1} file(s) in {output_path}")

if __name__ == "__main__":
    main()
