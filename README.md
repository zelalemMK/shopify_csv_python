# Shopify CSV Converter

A Python-based tool designed to process and convert large eCommerce product CSV files to Shopify's product data format. The tool handles image uploads to AWS S3 and supports parallel processing for improved performance.

## Features

- **Shopify Format Conversion**: Converts product data from custom CSV format to Shopify-compatible format
- **Parallel Image Upload**: Downloads product images and uploads them to AWS S3 using multiprocessing
- **File Segmentation**: Splits large dataframes into smaller, manageable CSV files (2000 rows per file)
- **Command-Line Interface**: Flexible CLI with configurable options
- **Error Handling**: Robust error handling for file operations, network requests, and S3 operations
- **Format Validation**: Verifies output against Shopify product template
- **Type Safety**: Full type hints for better code quality and IDE support

## Prerequisites

- Python 3.7+
- AWS Account with S3 access
- AWS credentials configured (via `~/.aws/credentials` or environment variables)

## Installation

1. Clone the repository:
```bash
git clone <repository-url>
cd shopify_csv_python
```

2. Create a virtual environment (recommended):
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. Install dependencies:
```bash
pip install -r requirements.txt
```

## Configuration

### AWS Credentials

Ensure your AWS credentials are configured. You can do this by:

1. Using AWS CLI:
```bash
aws configure
```

2. Or setting environment variables:
```bash
export AWS_ACCESS_KEY_ID=your_access_key
export AWS_SECRET_ACCESS_KEY=your_secret_key
export AWS_DEFAULT_REGION=us-east-1
```

## Usage

### Main Converter (Recommended)

Process a CSV file and convert it to Shopify format with parallel image upload:

```bash
python convert_cpu.py input_file.csv
```

With custom options:
```bash
python convert_cpu.py input_file.csv --bucket my-s3-bucket --output ./my_output
```

**Arguments:**
- `csv_file`: Path to input CSV file (required)
- `--bucket`: S3 bucket name (default: shopify-product-img-delete)
- `--output`: Output directory path (default: ./output)

### CSV Splitter Utility

Split a large CSV file into smaller chunks:

```bash
python split_csv.py input_file.csv output_directory 10
```

**Arguments:**
- `csv_file`: Path to input CSV file
- `output_dir`: Directory where split files will be saved
- `num_files`: Number of files to split into

## Input CSV Format

The script expects a CSV file with the following columns (by index):
- Column 0: SKU
- Column 1: Category
- Column 2: Description
- Column 9: Product Title
- Column 12: Price
- Column 22: Image Path

## Output

The script generates:
1. Multiple CSV files in Shopify format (split into chunks of 2000 rows)
2. Products uploaded to specified S3 bucket with updated image URLs
3. Validation report comparing output to Shopify template (if template exists)

## Code Quality

This project follows Python best practices:

- **Type Hints**: All functions have complete type annotations
- **Documentation**: Comprehensive docstrings for all functions
- **Error Handling**: Proper exception handling throughout
- **Code Style**: PEP 8 compliant with pylint configuration
- **Constants**: Magic numbers replaced with named constants

### Running Code Quality Checks

```bash
# Install pylint
pip install pylint

# Run pylint
pylint convert_cpu.py split_csv.py

# Type checking with mypy (optional)
pip install mypy
mypy convert_cpu.py split_csv.py
```

## Project Structure

```
shopify_csv_python/
├── convert_cpu.py        # Main converter with parallel processing
├── split_csv.py          # CSV splitting utility
├── Convert.py            # Legacy version (deprecated)
├── Convert_final.py      # Legacy version (deprecated)
├── requirements.txt      # Python dependencies
├── .pylintrc            # Pylint configuration
├── .gitignore           # Git ignore patterns
└── README.md            # This file
```

## Troubleshooting

### AWS Permissions Error
Ensure your AWS credentials have permissions for:
- `s3:CreateBucket`
- `s3:PutObject`
- `s3:GetObject`

### Memory Issues with Large Files
For very large CSV files, consider:
1. Increasing system memory
2. Using the CSV splitter first to create smaller chunks
3. Processing chunks separately

### Image Download Failures
- Check internet connectivity
- Verify source URLs are accessible
- Check for rate limiting on source server

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes with proper documentation and type hints
4. Run code quality checks
5. Submit a pull request

## License

[Add your license here]

## Support

For issues or questions, please open an issue on the GitHub repository
