# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased] - Code Quality Improvements

### Added
- **Type Hints**: Added comprehensive type annotations to all functions for better IDE support and type safety
- **Documentation**: Added detailed docstrings to all functions following Google style guide
- **Error Handling**: Implemented robust error handling with try-except blocks for:
  - File operations (FileNotFoundError, EmptyDataError)
  - Network requests (RequestException with timeout)
  - AWS S3 operations (ClientError)
  - Directory creation (OSError)
- **Configuration Options**: Added command-line arguments for:
  - Custom S3 bucket name (`--bucket`)
  - Custom output directory (`--output`)
- **Constants**: Replaced magic numbers with named constants:
  - Column indices (COL_SKU, COL_CATEGORY, etc.)
  - Default values (DEFAULT_BUCKET_NAME, DEFAULT_OUTPUT_PATH, etc.)
  - Chunk size (CHUNK_SIZE)
- **Project Files**:
  - `requirements.txt`: Python dependencies
  - `.pylintrc`: Code quality standards configuration
  - Comprehensive `.gitignore`: Python, IDE, and OS patterns
  - `CHANGELOG.md`: This file

### Changed
- **Variable Naming**: Improved variable names for better readability:
  - `cc` → `row_count`
  - `imgurl` → `image_url_list`
  - `imgname` → `img_name`
  - `catagory` → `category` (fixed typo)
  - `sku`, `price`, etc. → `sku_list`, `price_list`, etc.
- **Function Naming**:
  - `uploadimg()` → `upload_image()` (more Pythonic)
  - Improved function organization and structure
- **Error Messages**: Enhanced error messages with context and suggestions
- **Output Validation**: Improved format verification with detailed column comparison
- **Code Organization**: Moved hardcoded values to constants and configuration
- **Documentation**: Completely rewrote README.md with:
  - Detailed installation instructions
  - Usage examples with all options
  - Troubleshooting section
  - Code quality guidelines
  - Project structure overview

### Fixed
- **Off-by-one Error**: Fixed inconsistent row count calculation (`len(df.index) - 1` vs `len(df.index)`)
- **Hardcoded Paths**: Removed hardcoded paths like `/Users/zola/Downloads/shopifycsv`
- **Missing Directory Creation**: Added automatic output directory creation with error handling
- **Network Timeouts**: Added timeout to image download requests
- **Missing HTTP Status Checks**: Added `raise_for_status()` to catch HTTP errors
- **Incomplete Error Handling**: Now handles and reports errors during parallel processing

### Deprecated
- `Convert.py`: Legacy version without proper error handling or configuration
- `Convert_final.py`: Intermediate version, superseded by convert_cpu.py

### Improved
- **split_csv.py**: Complete rewrite with:
  - Type hints and docstrings
  - Command-line argument parsing
  - Error handling
  - Better output formatting
  - Fixed potential data loss in last chunk

## Code Quality Metrics

### Before
- No type hints
- No docstrings
- Minimal error handling
- Hardcoded configuration
- Magic numbers throughout
- Inconsistent naming

### After
- 100% type hint coverage
- Complete docstring documentation
- Comprehensive error handling
- Configurable via CLI arguments
- Named constants for all magic values
- PEP 8 compliant naming conventions
- Pylint-ready with configuration

## Migration Guide

If you're using older versions of the scripts:

### From Convert.py or Convert_final.py to convert_cpu.py

**Old usage:**
```bash
python Convert_final.py input.csv
```

**New usage:**
```bash
python convert_cpu.py input.csv --bucket your-bucket --output ./output
```

### From split_large_csv() to split_csv.py

**Old usage:**
```python
from split_csv import split_large_csv
split_large_csv('input.csv', '/path/to/output', 10)
```

**New usage:**
```bash
python split_csv.py input.csv /path/to/output 10
```

## Contributors

- Code quality improvements and refactoring: [Your Name]
