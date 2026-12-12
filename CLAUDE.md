# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is an **Intercom NPS → BigQuery & Google Sheets Dataflow Flex Template** that exports Net Promoter Score (NPS) survey responses from Intercom and processes them into structured analytics data. The pipeline:

- Fetches NPS survey answers from the Intercom content data export (all published versions of the survey question)
- Calculates NPS metrics (promoters, detractors, neutral) by month/quarter and survey language
- Appends the aggregated data to BigQuery
- Optionally fetches replies to NPS follow-up chats and writes reviews to Google Sheets

**Key Architecture**: Single Apache Beam pipeline using Dataflow Flex Template, processing data for multiple languages (ENG → country US, RU, JP) with language-specific survey configurations.

## Development Commands

### Local Development Setup
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
# Optional dev tools:
pip install ruff black pytest
```

### Testing and Code Quality
```bash
# Run tests (need apache-beam; googleapiclient is stubbed by tests/conftest.py)
python -m pytest -q tests

# Lint code
ruff nps_intercom.py
black --check nps_intercom.py

# Or use Makefile
make test
make lint
```

### Offline check against Intercom exports on disk (no Dataflow, no Intercom)
```bash
python tools/offline_check.py --start 2025-06-01 --end 2026-12-01 \
  --export /path/to/export_root --reference nps_monthly.csv
```
Runs the same parsing and aggregation functions as the pipeline on the CSV files of downloaded exports (`<export>/csv/`) and compares every month × language with a reference table (`locale, month, answered, promoters, passives, detractors`). `--monthly-run` emulates the regular monthly job, `--debug` removes the period filter.

### Local Pipeline Execution
```bash
# Basic run (previous month)
python nps_intercom.py \
  --api_key=YOUR_INTERCOM_API_KEY \
  --target_table=project:dataset.nps \
  --spreadsheet_id=YOUR_SHEET_ID

# Date range: every whole month of [start_date, end_date), surveys only, no Google Sheets
python nps_intercom.py \
  --api_key=YOUR_INTERCOM_API_KEY \
  --target_table=project:staging.nps_backfill \
  --start_date=2025-06-01 \
  --end_date=2026-12-01 \
  --fetch_chat_reviews=false

# Debug mode (every period of the export, no period filter)
python nps_intercom.py \
  --api_key=YOUR_INTERCOM_API_KEY \
  --target_table=project:dataset.nps \
  --spreadsheet_id=YOUR_SHEET_ID \
  --debug=true
```

### Deployment (Docker + GCP)
```bash
# With a local Docker: build, push, and deploy Flex Template
make build push template

# Without Docker: Cloud Build with the kaniko builder pushes the image, then rebuild the template file
make cloud-build template-only
```

Use a new image tag for every release (`IMAGE_TAG` in the Makefile), never overwrite an existing one. Before rewriting the template file copy the current one next to it in the bucket.

## Core Architecture

### Pipeline Structure (nps_intercom.py)
- **`nps_question_columns`, `extract_score`**: pure functions that find the answer of a row in all versions of the NPS question
- **`rows_from_csv`, `oneoff_receipt_ids`, `rows_from_archive`, `survey_answers`, `group_by_country`**: pure parsing of the export — only rows with an NPS score survive, deduplicated by `receipt_id`, dated by `received_at`; the receipt file supplies the receipt ids of the one-off surveys
- **`split_into_windows`, `whole_months`, `period_selection`, `nps_rows`**: pure period logic — export windows of at most 90 days, whole months of a date range, aggregation
- **`IntercomService`**: creates export jobs (one per window, one at a time), polls, downloads
- **`FetchIntercomData`**: DoFn that fetches the export and emits answers grouped by country
- **`CalculateNPS`**: DoFn that aggregates NPS per period and formats reviews
- **`WriteReviewsToSheets`**: batch writes review data to Google Sheets

### Data Flow
1. **Export jobs**: one Intercom content data export per window of at most 90 days; a date range longer than that is fetched window by window and merged
2. **Multi-language Processing**: a row counts once, for the language whose question it answers
3. **Dual Output**: NPS aggregates → BigQuery (append), reviews → Google Sheets (optional)
4. **Period Filtering**: regular job = one period back (`period_type`, `period_offset`); date range (`start_date` + `end_date`) = every whole month of the range; debug = no filter

### Key Configuration (NPS_SURVEYS)
```python
NPS_SURVEYS = {
    'ENG': {
        'series_name': 'Measure NPS® and follow-up_ENG',
        'survey_name_pattern': r'Q\d+ NPS Survey$',
        'nps_question': 'Thank you for choosing HEALBE!...',
        'country_code': 'US'
    },
    # RU and JP configurations
}
```
`nps_question` is the text of the series' NPS question (June 2025 on); `oneoff_question` / `oneoff_title` describe the one-off surveys `NPS_ENG` / `NPS_RU` / `NPS_JP` (2024 – May 2025). Only columns with these texts (with or without a ` (2)` … suffix) are read. An answer to the one-off question counts only when the receipt file of the export has the receipt with `content_title` = `oneoff_title` — the definition of the reference numbers; other surveys with the same text (`NPS_EarlyBirds_JP`) stay out.

### Dependencies
- **Apache Beam 2.66.0** with GCP extensions for Dataflow
- **Google APIs**: BigQuery, Sheets, Auth
- **Requests**: Intercom API communication
- **No pandas**: Uses stdlib csv module for Apache Beam compatibility

## Important Implementation Details

### Answer parsing
- The export keeps one column per published version of the question, with identical headers and ` (2)`-style suffixes; the score is read from all of them (leading integer 0–10)
- Files without NPS question columns are skipped by their header, so rows of other export files (`response`, `rating`, … columns) never count, in any mode; the receipt file is read only for the receipt ids of the one-off surveys
- The month of an answer is the UTC month of `received_at`; a row without it is skipped, never dated "now"
- Rows are deduplicated by `receipt_id` (overlapping windows)

### Date/Time Parsing
- Custom `parse_datetime()` function handles Unix epochs and ISO-8601 strings without pandas and returns naive UTC
- Dates passed to Intercom (`created_at_after` / `created_at_before`) are UTC day starts

### Error Handling & Resilience
- Retry logic for network errors and 5xx with exponential backoff
- A 429 on export job creation (limit of two active jobs per workspace) stops the pipeline at once, without retries; other requests honour `Retry-After`
- Export job polling with timeout protection (60 × 20 s per window)
- A failed job, a download error or a timeout fails the pipeline; a window without data yields no rows
- Batch processing for Google Sheets with partial failure recovery

### NPS calculation
- Promoters (9-10), Neutral (7-8), Detractors (0-6); only survey answers count, chat replies never do
- BigQuery write is `WRITE_APPEND`: one row per month and language only because the job runs once a month

### Google Sheets Integration
- Skipped entirely when `--spreadsheet_id` is empty; the conversation search is skipped when `--fetch_chat_reviews=false`
- Auto-creates "NPS Reviews" sheet if not exists
- Appends to existing data (finds next empty row)
- Batch writes (50 rows per batch) with progress logging

## Configuration Files

- **Dockerfile**: Dataflow Flex Template launcher image
- **metadata.json**: Template parameter definitions and validation
- **Makefile**: Build, push, template deployment automation (`cloud-build` and `template-only` need no local Docker)
- **cloudbuild.yaml**: Cloud Build with the kaniko builder (the regular docker builder fails on the Dataflow base image)
- **setup.py**: Python package configuration for Dataflow workers
- **tools/offline_check.py**: offline reconciliation of the pipeline logic with exports on disk
- **tools/launch_template.py**: launch of the Flex Template through the Dataflow REST API (`validateOnly` first, key from an env file)
- **tools/bq_backup_table.py**, **tools/bq_replace_rows.py**, **tools/bq_common.py**: backup of the BigQuery table and replacement of a month range in one transaction (checks, dry run, verification)
