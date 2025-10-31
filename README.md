# Spray

A high-performance Go tool for streaming NDJSON files from Google Cloud Storage and sending HTTP requests at a controlled rate.

## Features

- **Interactive Workflow**: Preview files and sample requests before sending (with confirmation prompts)
- **Smart Caching**: Caches GCS file listings and downloads for faster repeated runs
- **Smart GCS Streaming**: Streams files from GCS with intelligent prefetching to minimize memory usage
- **Exact Date Matching**: Only processes files from the exact date specified (based on GCS file metadata)
- **Data Selection & Filtering**: Use `-select` to extract specific data, then `-filter` to include only matching records
- **Field Scrambling**: Anonymize/scramble specific fields with UUID generation (supports arrays with `[]` wildcards)
- **JSON Augmentation**: Merge additional JSON data at specific paths (useful for adding test markers or metadata)
- **Random Sampling**: Randomly shuffle records before sending (useful for load testing)
- **Rate Control**: Precise requests-per-second (RPS) limiting
- **Real-time Metrics**: Track success/failure rates, latencies, and throughput
- **Memory Efficient**: Processes large datasets without loading everything into memory
- **Concurrent Prefetching**: Downloads next files while processing current ones

## Installation

### Via go install (Recommended)

```bash
go install github.com/tcornell05/spray@latest
```

### From Source

```bash
git clone https://github.com/tcornell05/spray.git
cd spray
go build
```

## Prerequisites

- Go 1.24+
- Google Cloud credentials configured (via `gcloud auth application-default login` or service account)
- GCS bucket with NDJSON files

## Usage

Spray runs in an **interactive mode** by default, prompting you to review files and sample requests before sending. This ensures you know exactly what data will be sent where.

### Interactive Workflow

When you run spray, it will:

1. **List matched files** - Shows all GCS files that match your criteria with metadata
2. **Prompt for confirmation** - Ask if you want to continue
3. **Show sample requests** - Displays 3 sample records that will be sent (after jq filtering)
4. **Prompt for confirmation** - Ask if you're ready to start sending
5. **Send requests** - Processes all files and sends requests at the specified RPS

### Basic Example

```bash
spray \
  -bucket my-bucket \
  -prefix data/logs/ \
  -date 2024-03-15 \
  -url https://api.example.com/events \
  -rps 100

# Output:
# === Spray Configuration ===
# GCS Bucket: gs://my-bucket/data/logs/
# ...
# Found 150 files to process
#
# Files to process (showing first 10 and last 10):
#   [1] data/logs/2024-03-15-23.ndjson
#       Updated: 2024-03-15T23:59:00Z, Size: 45.23 MB
#   ...
#
# Continue with these files? [y/N]: y
#
# Fetching sample records from first file...
#
# Sample records that will be sent (showing 3):
# --- Sample 1 ---
# {"user_id":"12345","event":"page_view","timestamp":"2024-03-15T10:30:00Z"}
# ...
#
# These requests will be sent to: POST https://api.example.com/events
# Start sending requests? [y/N]: y
```

### Non-Interactive Mode (CI/CD)

For automated scripts, use the `-yes` flag to skip confirmation prompts:

```bash
spray \
  -bucket my-bucket \
  -prefix data/logs/ \
  -date 2024-03-15 \
  -url https://api.example.com/events \
  -rps 100 \
  -yes
```

### Advanced Examples

#### With Selection and Filtering

Extract a nested object and filter for specific records:

```bash
spray \
  -bucket my-bucket \
  -prefix bid-logs/ \
  -date 2024-03-15 \
  -select '.publisher.request' \
  -filter '.site.id == "abc123"' \
  -url https://api.example.com/ingest \
  -rps 100
```

For field names with hyphens, use quotes or brackets:

```bash
spray \
  -bucket my-bucket \
  -prefix logs/ \
  -date 2024-03-15 \
  -select '.dsp."my-dsp-name".request' \
  -filter '.imp[0].bidfloor > 1.0' \
  -url https://api.example.com/process \
  -rps 50
```

Transform the payload before sending:

```bash
spray \
  -bucket my-bucket \
  -prefix raw-data/ \
  -select '{id: .user_id, action: .event_name, timestamp: .occurred_at}' \
  -url https://api.example.com/track \
  -rps 100
```

#### With Field Scrambling

Scramble sensitive IDs before sending (generates UUIDs for string fields):

```bash
spray \
  -bucket my-bucket \
  -prefix bid-logs/ \
  -date 2024-03-15 \
  -select '.publisher.request' \
  -scramble '.id,.imp[].id' \
  -scramble-suffix '_test' \
  -url https://api.example.com/ingest \
  -rps 100
```

This will replace the specified fields with generated UUIDs plus suffix:
```json
// Before scrambling:
{"id":"abc123","imp":[{"id":"imp1"},{"id":"imp2"}]}

// After scrambling:
{"id":"f47ac10b-58cc-4372-a567-0e02b2c3d479_test","imp":[{"id":"6ba7b810-9dad-11d1-80b4-00c04fd430c8_test"},{"id":"550e8400-e29b-41d4-a716-446655440000_test"}]}
```

#### With JSON Augmentation

Add or merge JSON data at specific paths:

```bash
spray \
  -bucket my-bucket \
  -prefix bid-logs/ \
  -date 2024-03-15 \
  -select '.publisher.request' \
  -filter '.site.id == "abc123"' \
  -augment-path '.imp[].ext' \
  -augment-json '{"test_marker":true,"environment":"staging"}' \
  -url https://api.example.com/ingest \
  -rps 100
```

This merges the JSON into each array element's `ext` field:
```json
// Before augmentation:
{"imp":[{"id":"1","ext":{"gpid":"/123/ad"}},{"id":"2","ext":{"gpid":"/456/ad"}}]}

// After augmentation:
{"imp":[{"id":"1","ext":{"gpid":"/123/ad","test_marker":true,"environment":"staging"}},{"id":"2","ext":{"gpid":"/456/ad","test_marker":true,"environment":"staging"}}]}
```

#### With Authentication

Using a bearer token:

```bash
spray \
  -bucket my-bucket \
  -prefix secure-data/ \
  -url https://api.example.com/ingest \
  -token "your-auth-token-here" \
  -rps 200
```

With custom headers:

```bash
spray \
  -bucket my-bucket \
  -prefix data/ \
  -url https://api.example.com/events \
  -headers "X-API-Key:abc123,X-Client-ID:client-001" \
  -rps 150
```

#### Different HTTP Methods

```bash
spray \
  -bucket my-bucket \
  -prefix updates/ \
  -url https://api.example.com/resource \
  -method PUT \
  -rps 50
```

#### Random Sampling

Randomly shuffle all records before sending (useful for load testing):

```bash
spray \
  -bucket my-bucket \
  -prefix test-data/ \
  -date 2024-03-15 \
  -select '.requests[]' \
  -url https://api.example.com/load-test \
  -rps 500 \
  -random
```

#### High-Performance Setup

Process at 1000 RPS with increased prefetching:

```bash
spray \
  -bucket my-bucket \
  -prefix high-volume/ \
  -date 2024-03-15 \
  -url https://api.example.com/bulk \
  -rps 1000 \
  -prefetch 5 \
  -verbose
```

## Caching

Spray automatically caches GCS file listings and downloaded files to speed up repeated runs. This is especially useful when:
- Testing with different jq filters on the same data
- Debugging and iterating on request payloads
- Re-running failed jobs without re-downloading from GCS

### Cache Behavior

- **File Listings**: Cached for 1 hour (checks GCS metadata dates)
- **Downloaded Files**: Cached indefinitely (streamed to disk while processing)
- **Location**: `~/.cache/spray/` by default

### Examples

```bash
# Use default caching (recommended)
spray -bucket my-bucket -prefix data/ -date 2024-03-15 -url https://api.example.com

# Disable caching (always fetch fresh from GCS)
spray -bucket my-bucket -prefix data/ -date 2024-03-15 -url https://api.example.com -no-cache

# Custom cache directory
spray -bucket my-bucket -prefix data/ -date 2024-03-15 -url https://api.example.com -cache-dir /tmp/spray-cache
```

### Cache Benefits

On subsequent runs with the same bucket/prefix/date:
- **No GCS API calls** for file listing (if cache is fresh)
- **No file downloads** from GCS (files read from local cache)
- **Faster iteration** when testing filters or endpoints
- **Bandwidth savings** especially for large files

## Command-Line Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-bucket` | (required) | GCS bucket name |
| `-url` | (required) | Target endpoint URL |
| `-prefix` | "" | GCS object prefix/path |
| `-date` | today | Target date (YYYY-MM-DD), only processes files from this exact date (based on GCS metadata) |
| `-select` | "." | jq expression to extract/transform each line |
| `-filter` | "" | jq filter - only include records where this evaluates to non-null/true (e.g., '.site.id == "abc"') |
| `-scramble` | "" | Comma-separated jq field paths to scramble (e.g., '.id,.imp[].id') |
| `-scramble-prefix` | "" | Prefix to add to scrambled string values |
| `-scramble-suffix` | "" | Suffix to add to scrambled string values (e.g., '_test') |
| `-augment-path` | "" | Path to augment (e.g., '.imp[].ext' for arrays, '.site' for objects) |
| `-augment-json` | "" | JSON to merge at augment path (e.g., '{"test":true}') |
| `-rps` | 10 | Requests per second |
| `-method` | "POST" | HTTP method (GET, POST, PUT, PATCH) |
| `-token` | "" | Bearer token for Authorization header |
| `-headers` | "" | Custom headers in format 'Key1:Value1,Key2:Value2' |
| `-prefetch` | 2 | Number of files to prefetch |
| `-no-cache` | false | Disable caching of GCS listings and files |
| `-cache-dir` | `~/.cache/spray` | Cache directory for GCS data |
| `-random` | false | Randomly shuffle records before sending |
| `-pretty` | false | Pretty-print JSON responses with colors |
| `-verbose` | false | Verbose output (shows individual request/response details) |
| `-yes` | false | Skip confirmation prompts (auto-confirm all) |

## Field Scrambling

The `-scramble` flag allows you to anonymize/scramble specific fields before sending requests. This is useful for:
- **Privacy compliance**: Anonymize PII before sending to third parties
- **Testing**: Generate realistic but fake IDs for testing environments
- **Data sharing**: Share request patterns without exposing sensitive data

### How Scrambling Works

1. Applied **after** jq filtering
2. Generates **UUIDs** for string fields
3. Generates **random numbers** for numeric fields
4. Preserves **JSON structure** (nested objects, arrays)
5. Applied to **both preview samples and all requests**

### Scrambling Examples

```bash
# Scramble a single field
-scramble '.id'

# Scramble multiple fields (comma-separated)
-scramble '.id,.impid,.bidid'

# Scramble nested fields
-scramble '.publisher.request.id,.publisher.request.impid'

# Scramble a field in ALL elements of an array (array wildcard)
-scramble '.imp[].id'

# Scramble multiple fields in array elements
-scramble '.imp[].id,.imp[].tagid,.site.publisher.id'

# Complex nested array paths
-scramble '.publisher.request.imp[].id,.publisher.request.imp[].banner.id'

# Combine with filtering
-filter '.publisher' -scramble '.request.imp[].id,.id'
```

### What Gets Scrambled

- **Strings**: Replaced with UUID v4 (e.g., `"f47ac10b-58cc-4372-a567-0e02b2c3d479"`)
- **Numbers**: Replaced with random number (0-999999999)
- **Booleans/Nulls**: Preserved as-is
- **Objects/Arrays**: Structure preserved, values inside scrambled

## jq Filter Examples

The `-filter` flag accepts any valid jq expression. Here are some common patterns:

### Identity (default)
```bash
-filter '.'
# Sends the entire JSON object as-is
```

### Select by Field
```bash
-filter 'select(.status == "active")'
# Only sends records where status is "active"
```

### Transform Structure
```bash
-filter '{user: .user_id, event: .event_name, ts: .timestamp}'
# Restructures the JSON payload
```

### Multiple Conditions
```bash
-filter 'select(.amount > 100 and .currency == "USD")'
# Only sends records matching both conditions
```

### Nested Field Access
```bash
-filter 'select(.metadata.region == "us-east-1")'
# Filter based on nested fields
```

### Array Operations
```bash
-filter 'select(.tags | contains(["important"]))'
# Filter records where tags array contains "important"
```

## Output

### Progress Output (default)
```
Found 15 files to process
Starting to send requests at 100 RPS to https://api.example.com/events
Processing file: data/logs/2024-03-15.ndjson
[5m30s] Requests: 33000 | Success: 32950 (99.8%) | Failed: 50 | RPS: 100.0 | Avg Latency: 45ms
```

### Summary Output
```
=== Summary ===
Total Duration: 5m30s
Total Requests: 33000
Successful: 32950 (99.85%)
Failed: 50 (0.15%)
Actual RPS: 100.01

Latency:
  Min: 12ms
  Avg: 45ms
  Max: 234ms
```

## How It Works

1. **File Discovery**: Lists all NDJSON files in the specified GCS bucket/prefix, filtering to exact date match only (using GCS file metadata)
2. **Interactive Preview**: Shows matched files and prompts for confirmation
3. **Sample Generation**: Fetches and displays sample records from the first file (after applying jq filter)
4. **Confirmation**: Prompts user to confirm before sending requests
5. **Smart Prefetching**: Downloads files in the background while processing current files
6. **Streaming Processing**: Reads files line-by-line without loading entire files into memory
7. **jq Filtering**: Applies filter expression to each JSON line
8. **Rate-Limited Sending**: Sends filtered records as HTTP requests at the specified RPS
9. **Metrics Tracking**: Continuously tracks and reports success/failure rates and latencies

## Performance Tips

- **Increase prefetch count** (`-prefetch`) for high RPS to ensure continuous data flow
- **Use verbose mode** (`-verbose`) for debugging, but disable for maximum performance
- **Tune RPS** based on your target endpoint's capacity
- **Use specific jq filters** to reduce unnecessary requests
- **Consider network latency** when setting RPS limits

## Error Handling

- Invalid JSON lines are logged and skipped
- Failed HTTP requests are counted but don't stop execution
- Network errors are retried automatically by the HTTP client
- Press Ctrl+C for graceful shutdown with final metrics

## GCS Authentication

Spray uses Google Cloud's default authentication. Set up credentials using one of:

```bash
# Application default credentials (recommended for local development)
gcloud auth application-default login

# Service account (recommended for production)
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account-key.json"
```

## License

MIT License - see LICENSE file for details

## Contributing

Contributions welcome! Please open an issue or submit a pull request.

## Examples in the Wild

Coming soon! Share your use case by opening an issue.
