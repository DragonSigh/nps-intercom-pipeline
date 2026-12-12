# Intercom NPS → BigQuery & Google Sheets Dataflow Flex Template

Deployable Flex-Template that exports Net Promoter Score (NPS) survey responses from Intercom, aggregates metrics and writes the results to:

- **BigQuery**: aggregated NPS per month & survey language (rows are appended, or rewritten together with the previous months in restatement mode)
- **BigQuery** (optional): free-form answers — replies to the NPS follow-up chats and the texts written into the one-off surveys
- **Google Sheets** (optional): the same free-form answers, rows with a text only, in the six-column layout of the existing sheet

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

Leave `--spreadsheet_id` empty to skip Google Sheets; `--fetch_chat_reviews=false` skips the follow-up chats. Both are off in the example above: the run only reads the export and writes BigQuery.

### Restatement of the previous months (late answers)

```bash
python nps_intercom.py \
  --api_key=YOUR_INTERCOM_API_KEY \
  --target_table=project:dataset.nps \
  --restate_months=3
```

`--restate_months=N` (regular monthly job only) reports the last month and the N months before it and rewrites all of them in the target table in one transaction (`DELETE` + `INSERT`), so late answers — given after the end of the month of their survey — get in with the following runs, and a rerun leaves no duplicates. The export then runs from the first day of the earliest of these months to today. Default is `0` (off): the scheduled job keeps appending the reported month only. The review sheet then gets only the texts of the latest reported month.

### Free-form answers

```bash
python nps_intercom.py \
  --api_key=YOUR_INTERCOM_API_KEY \
  --target_table=project:dataset.nps \
  --reviews_table=project:dataset.nps_reviews
```

With `--reviews_table` the free-form answers go to a BigQuery table: every reply the contact wrote in a follow-up chat of the series (the chat is found by the `conversation_id` of the branch receipt, one request per replied branch; a reply is known from the receipt row or from a reply event of any export window, because a receipt row is exported only in the window of its send) and every text written into the one-off surveys of 2024–2025 (the text is in the export itself). Each record carries the language of the survey, the time the survey was sent, the time of the reply, the score of that survey (NULL when the survey is not found), the branch kind read from the first message of the chat, the text and the conversation id. The rows of the collected receipts are replaced in one transaction. `tools/backfill_reviews.py` collects the whole history from exports on disk.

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

After the export is parsed, the pipeline compares the NPS survey receipts that have an answer event with the answers it counted; when answers are missing or a survey row carries an NPS-like value outside the configured question columns (a re-issued question text), it writes a warning with the counters and the column names into the log — and keeps running. A new question text then goes into `NPS_SURVEYS`.

`make template-only` rewrites the Flex Template file from `IMAGE` and `metadata.json`; keep a copy of the previous template next to it and never overwrite an existing image tag.

### The review sheet and the worker's credentials

The sheet is an optional second copy of the free-form answers; the primary one is the BigQuery table (`--reviews_table`). The simplest setup is to leave `--spreadsheet_id` empty: the job builds no sheet step at all and needs none of what follows below (`tests/test_run_graph.py` covers this).

The Sheets API accepts only the `spreadsheets` (or Drive) OAuth scope. On a Dataflow worker the default credentials belong to the worker service account, but their token carries the scopes of the VM (`cloud-platform` and a few more) — asking `google.auth.default(scopes=[...])` for another scope changes nothing, and the Sheets API answers `403 ACCESS_TOKEN_SCOPE_INSUFFICIENT`. So, without `--credentials_path`, the pipeline asks the IAM Credentials API for a short-lived token of the same service account with the Sheets scope (no key file). That needs the worker service account to hold `roles/iam.serviceAccountTokenCreator` on itself:

```bash
gcloud iam service-accounts add-iam-policy-binding PROJECT_NUMBER-compute@developer.gserviceaccount.com \
  --member=serviceAccount:PROJECT_NUMBER-compute@developer.gserviceaccount.com \
  --role=roles/iam.serviceAccountTokenCreator --project=PROJECT_ID
```

With `--credentials_path` a service-account key file is used instead. A failed sheet write fails the job (it used to be swallowed: the sheet had not been updated for a year and a half while the job stayed green); the sheet is written after the BigQuery tables.

## 5 Backfill tools (BigQuery)

```bash
# copy the production table to a backup table + CSV snapshot, print the control numbers
python tools/bq_backup_table.py --source healbe-1071:backend.nps_metrics \
  --copy-to healbe-1071:staging.nps_metrics_backup_YYYYMMDD --csv snapshot.csv

# checks + dry run; add --execute to replace the rows of a month range in one transaction
python tools/bq_replace_rows.py --target healbe-1071:backend.nps_metrics \
  --draft healbe-1071:staging.nps_backfill_YYYYMM_YYYYMM --from 2025-06 --to 2026-11 \
  --backup healbe-1071:staging.nps_metrics_backup_YYYYMMDD [--execute]

# free-form answers of all exports on disk into a BigQuery table
python tools/backfill_reviews.py --export /path/to/export_root --env-file /path/to/.env \
  --out reviews.ndjson --table project:staging.nps_reviews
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

The reviews table (`--reviews_table`): `conversation_id`, `receipt_id`, `user_uuid` (Intercom contact id), `user_external_id` (user id from the survey receipt), `user_name`, `user_email`, `country` (survey language), `survey_received_at` TIMESTAMP, `answered_at` TIMESTAMP, `score` INTEGER (nullable), `followup_kind` (promoter / neutral / detractor, nullable), `review` (text), `source` (`survey_chat` / `survey_text`).

---

## Intercom API specifics

1. Authentication: `Authorization: Bearer <API_KEY>`
2. Export job limits: one job covers at most 90 days; at most two active export jobs per workspace (a third gets HTTP 429 — the pipeline stops at once, without retries); a finished job can be downloaded for a week.
3. Export job is used instead of REST pagination, which significantly reduces API calls and avoids timeouts.
4. A failed export job, a download error or a polling timeout fails the pipeline instead of writing an incomplete month. A window without data (`no_data`) yields no rows.
