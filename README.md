# Intercom NPS → BigQuery & Google Sheets Dataflow Flex Template

Deployable Flex-Template that exports Net Promoter Score (NPS) survey responses from Intercom, aggregates metrics and writes the results to:

- **BigQuery**: aggregated NPS per month & survey language (rows are appended)
- **Google Sheets** (optional): reviews

---

## 1 Local Development

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
# optional: install dev tools
pip install ruff black pytest
python -m pytest -q tests
```

The tests cover the answer parsing (all survey versions of the question), the date-range windows and the period selection; they need `apache-beam` but neither Intercom nor Google APIs.

## 2 Usage Examples

### Default (previous calendar month) — the regular monthly job

```bash
python nps_intercom.py \
  --api_key=YOUR_INTERCOM_API_KEY \
  --target_table=project:dataset.nps \
  --spreadsheet_id=YOUR_SHEET_ID
```

One export job for the previous month, one row per survey language for that month.

### Date range (backfills, rehearsals)

```bash
python nps_intercom.py \
  --api_key=YOUR_INTERCOM_API_KEY \
  --target_table=project:staging.nps_backfill \
  --start_date=2025-06-01 \
  --end_date=2026-12-01 \
  --fetch_chat_reviews=false
```

When both `--start_date` and `--end_date` are given, every **whole month** of the half-open range `[start_date, end_date)` is reported — no `--debug=true` needed. Dates are UTC. A month that the range cuts (a mid-month `start_date` or `end_date`) is not reported, so a range never writes a partial month next to the full one of the monthly job. Intercom exports at most 90 days per job, so a longer range is fetched in consecutive windows (one export job at a time) and the answers are merged before the calculation.

Leave `--spreadsheet_id` empty to skip Google Sheets; `--fetch_chat_reviews=false` skips the conversation search. Both are off in the example above: the run only reads the export and writes BigQuery.

### Debug mode (aggregate every period of the export, no period filter)

```bash
python nps_intercom.py \
  --api_key=YOUR_INTERCOM_API_KEY \
  --target_table=project:dataset.nps \
  --spreadsheet_id=YOUR_SHEET_ID \
  --debug=true
```

## 3 How answers are counted

- The Intercom content data export keeps survey answers in `answer_combined_*.csv`, one column per published version of the question. The series has six versions per language; Intercom gives all of them the same header and tells them apart with suffixes like ` (2)`. The score is read from **all** versions; a row without a score is not an answer.
- Rows of the other export files (receipts, long-format answers with a generic `response` column, events) are skipped by their header and are never counted, in any mode.
- The month of an answer is the month of `received_at` (the time the survey was sent, UTC). A row without `received_at` is skipped.
- Country is the survey language: `RU` → RU, `ENG` → US, `JP` → JP.
- The one-off surveys `NPS_ENG`, `NPS_RU`, `NPS_JP` (2024 – May 2025) used another question text. An answer to it counts only when the receipt file of the export names the survey (`content_title` is one of these three), so other surveys that share the text — `NPS_EarlyBirds_JP` — stay out. The series question needs no such proof.
- NPS classes: promoters 9–10, neutral 7–8, detractors 0–6.
- Rows are deduplicated by `receipt_id`, so neighbouring export windows may overlap without double counting.

Things to know about the export itself:

- An export window includes the answers **given** in the window, whatever the send date, plus the surveys sent in the window. A monthly job run on the 1st therefore misses the answers given after its export (a few per cent of a month); a later date-range run picks them up.
## 4 Deployment

```bash
make build push template          # with a local Docker
make cloud-build template-only    # without Docker: Cloud Build (kaniko) pushes the image, then the template file
```

`make template-only` rewrites the Flex Template file from `IMAGE` and `metadata.json`; keep a copy of the previous template next to it and never overwrite an existing image tag.

## 5 Backfill tools (BigQuery)

```bash
# copy the production table to a backup table + CSV snapshot, print the control numbers
python tools/bq_backup_table.py --source healbe-1071:backend.nps_metrics \
  --copy-to healbe-1071:staging.nps_metrics_backup_YYYYMMDD --csv snapshot.csv

# checks + dry run; add --execute to replace the rows of a month range in one transaction
python tools/bq_replace_rows.py --target healbe-1071:backend.nps_metrics \
  --draft healbe-1071:staging.nps_backfill_YYYYMM_YYYYMM --from 2025-06 --to 2026-11 \
  --backup healbe-1071:staging.nps_metrics_backup_YYYYMMDD [--execute]
```

Both use the access token of the active gcloud account; a dry run of the DML is also the check that the account
may modify the table (BigQuery refuses it with `bigquery.tables.updateData denied` otherwise).

## 6 Offline check against exports on disk

```bash
python tools/offline_check.py --start 2025-06-01 --end 2026-12-01 \
  --export /path/to/export_root --export /path/to/another_export_root \
  --reference nps_monthly.csv
```

Runs the parsing and the aggregation of the pipeline on CSV files of Intercom exports already downloaded (no Dataflow, no Intercom) and compares every month × language with a reference table.

## 7 BigQuery Schema

| Field       | Type    | Description                                 |
|-------------|---------|---------------------------------------------|
| month       | STRING  | YYYY-MM                                     |
| country     | STRING  | Survey language (US, RU, JP)                |
| total       | INTEGER | Total number of responses                   |
| promoters   | INTEGER | Responses with score 9-10                   |
| neutral     | INTEGER | Responses with score 7-8                    |
| detractors  | INTEGER | Responses with score 0-6                    |

---

## Intercom API specifics

1. Authentication: `Authorization: Bearer <API_KEY>`
2. Export job limits: one job covers at most 90 days; at most two active export jobs per workspace (a third gets HTTP 429 — the pipeline stops at once, without retries); a finished job can be downloaded for a week.
3. Export job is used instead of REST pagination, which significantly reduces API calls and avoids timeouts.
4. A failed export job, a download error or a polling timeout fails the pipeline instead of writing an incomplete month. A window without data (`no_data`) yields no rows.
