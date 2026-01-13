# GCS Upload Feature

## Overview

The `qdownload` tool now supports uploading existing CSV files to Google Cloud Storage (GCS) with automatic retry mechanisms for handling transient network errors.

## Command Syntax

```bash
./qdownload --gcs-bucket <bucket-name> upload -s <source-dir> -d <destination-dir>
```

### Global Flags
- `--gcs-bucket, -b` - GCS bucket name (required)
- `--parallelism, -p` - Number of parallel uploads (default: 8)
- `--detailed-logging, -d` - Enable detailed debug logging

### Upload Command Flags
- `--source-dir, -s` - Local directory containing CSV files to upload (required)
- `--destination-dir, -d` - Destination folder path in the GCS bucket (required)

## Examples

### Basic Upload
```bash
./qdownload --gcs-bucket prd-backfill-raw-data-001 upload -s data-20260110 -d 62
```

### Upload with Increased Parallelism
```bash
./qdownload --gcs-bucket prd-backfill-raw-data-001 -p 16 upload -s data-20260110 -d 62
```

### Upload with Debug Logging
```bash
./qdownload --gcs-bucket prd-backfill-raw-data-001 --detailed-logging upload -s data-20260110 -d 62
```

## Features

### Automatic Retry Mechanism
- **3 retry attempts** per file
- **Exponential backoff**: 2s after 1st failure, 4s after 2nd failure
- Handles transient network errors automatically (e.g., "http2: client connection lost")

### File Preservation
- Original filenames are preserved
- No automatic renaming or timestamp additions
- Files uploaded as-is to specified destination folder

### Parallel Processing
- Default: 8 concurrent uploads
- Configurable via `-p` flag
- Recommended: 16-32 for large datasets with good network bandwidth

### GCS Path Structure
Files are uploaded to: `gs://<bucket>/<destination-dir>/<filename>`

Example:
```
gs://prd-backfill-raw-data-001/62/AAPL.csv
gs://prd-backfill-raw-data-001/62/GOOGL.csv
```

## Performance

### Test Results (January 2026)
- **Dataset**: 1,051 CSV files, 12GB total
- **Parallelism**: 8 workers
- **Time**: ~40 minutes
- **Success rate**: 100% (with retry mechanism)

### File Size Impact
Large files take proportionally longer:
- Small files (1-10MB): 2-10 seconds
- Medium files (20-50MB): 20-60 seconds
- Large files (100-150MB): 120-180 seconds

### Optimization Tips
1. Increase parallelism for large datasets: `-p 16` or `-p 32`
2. Monitor network bandwidth utilization
3. Use detailed logging to track progress: `--detailed-logging`

## Verification

Check uploaded file count:
```bash
gsutil ls gs://<bucket>/<destination-dir>/ | wc -l
```

List uploaded files:
```bash
gsutil ls gs://<bucket>/<destination-dir>/
```

## Authentication

Requires Google Cloud authentication:
```bash
gcloud auth login
# or
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/credentials.json
```

## Error Handling

### Transient Errors
Automatically retried up to 3 times:
- Network connection lost
- HTTP/2 errors
- Temporary service unavailable

### Permanent Errors
Logged and skipped:
- File not found
- Permission denied
- Invalid bucket name

## Integration with Download

The upload functionality can also be triggered automatically after downloads:

```bash
./qdownload --gcs-bucket prd-backfill-raw-data-001 eod -s 20260101 -e 20260112 AAPL,GOOGL
```

This downloads data and automatically uploads to GCS with auto-generated paths:
`raw/YYYY-MM-DD/dataType/SYMBOL.csv`

## Notes

- Existing files in GCS are overwritten without warning
- No compression during upload (files uploaded as-is)
- Upload progress logged to stdout/stderr
- Failed uploads after 3 retries are logged as errors
