import apache_beam as beam
import typing
import argparse
import logging
import requests
import time
import io
import gzip
import zipfile
import re
import os
import json
from datetime import datetime, date, timedelta, timezone

import csv
import math
import google.auth
from google.oauth2 import service_account
from googleapiclient.discovery import build

from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery


# Размер батча для Google Sheets
BATCH_SIZE = 50
MAX_RETRIES = 3

# Intercom content data export: one job covers at most 90 days and a workspace may have two active jobs at a time.
# https://developers.intercom.com/docs/references/rest-api/api.intercom.io/data-export/createdataexport
EXPORT_WINDOW_DAYS = 90
EXPORT_POLL_ATTEMPTS = 60   # status checks per export job
EXPORT_POLL_SECONDS = 20    # seconds between status checks

# NPS survey configuration (остается той же).
# nps_question: the question of the series «Measure NPS® and follow-up» (June 2025 on), all published versions.
# oneoff_question / oneoff_title: the one-off surveys NPS_ENG / NPS_RU / NPS_JP (2024 – May 2025) used another text;
# an answer to it counts only when the receipt file names the survey (content_title = oneoff_title), so that other
# surveys sharing the text (NPS_EarlyBirds_JP) stay out — the definition of the reference numbers.
NPS_SURVEYS = {
    'ENG': {
        'series_name': 'Measure NPS® and follow-up_ENG',
        'survey_name_pattern': r'Q\d+ NPS Survey$',
        'nps_question': 'Thank you for choosing HEALBE! How likely is it that you would recommend HEALBE GoBe to a friend or colleague?',
        'oneoff_question': 'How likely is it that you would recommend HEALBE GoBe to a friend or colleague',
        'oneoff_title': 'NPS_ENG',
        'country_code': 'US'
    },
    'RU': {
        'series_name': 'Measure NPS® and follow-up_RU',
        'survey_name_pattern': r'Q\d+ NPS Survey RU$',
        'nps_question': 'Спасибо за ваш выбор HEALBE! Пожалуйста, оцените вероятность того, что вы порекомендуете наш продукт друзьям и знакомым',
        'oneoff_question': 'Пожалуйста, оцените вероятность того, что вы порекомендуете наш продукт друзьям и знакомым:',
        'oneoff_title': 'NPS_RU',
        'country_code': 'RU'
    },
    'JP': {
        'series_name': 'Measure NPS® and follow-up_JP',
        'survey_name_pattern': r'Q\d+ NPS Survey JP$',
        'nps_question': 'GoBeデバイスを利用いただき、ありがとうございます。友人やご家族のメンバーにGoBeをお勧めしますか？',
        'oneoff_question': '友人やご家族のメンバーにGoBeをお勧めしますか？',
        'oneoff_title': 'NPS_JP',
        'country_code': 'JP'
    }
}

# BigQuery schema definition
NPS_SCHEMA = {
    'fields': [
        {'name': 'month', 'type': 'STRING'},
        {'name': 'country', 'type': 'STRING'},
        {'name': 'total', 'type': 'INTEGER'},
        {'name': 'promoters', 'type': 'INTEGER'},
        {'name': 'neutral', 'type': 'INTEGER'},
        {'name': 'detractors', 'type': 'INTEGER'}
    ]
}

# ------------- NEW CONSTANTS FOR CHAT FLOW DETECTION -----------------------
# Regex patterns to detect NPS follow-up chats in different languages.
# These are matched against the *admin* starter message (HTML stripped).
NPS_CHAT_PATTERNS = {
    'ENG': {
        'promoter': r'Thank you for the great rating',
        'neutral': r'In your opinion, what would make',
        'detractor': r'we noticed that your experience',
    },
    'RU': {
        'promoter': r'Спасибо за высокую оценку',
        'neutral': r'Нам важно стать лучше',
        'detractor': r'мы видим, что вы оценили',
    },
    'JP': {
        'promoter': r'素晴らしい評価',
        'neutral': r'ご評価いただき',
        'detractor': r'ご期待に添えずご満足いただけなかった',
    },
}

# Mapping from category to a representative numeric score so that downstream
# logic expecting an integer score can continue to work. These values are *not*
# included in the official NPS calculation – CalculateNPS excludes chat-sourced
# scores – but they remain useful for filtering/export.
CHAT_CATEGORY_SCORE = {
    'promoter': 10,
    'neutral': 8,
    'detractor': 6,
}


def nps_question_columns(row, nps_question):
    """Columns of an export row that hold the answer to the NPS question.

    The survey has several published versions. In the Intercom export every version is a separate
    column with the same question text, and Intercom tells them apart with suffixes like " (2)",
    " (3)". Only one version keeps the exact name, so matching the exact name alone counts one
    version out of six.

    ``nps_question`` is one question text or a list of them; the exact name comes first, then the
    suffixed versions.
    """
    questions = [nps_question] if isinstance(nps_question, str) else list(nps_question or [])
    columns = []
    for question in questions:
        if not question:
            continue
        prefix = question + ' ('
        columns += [c for c in row if c == question]
        columns += sorted(c for c in row if c.startswith(prefix))
    return columns


def extract_score(row, nps_question=None):
    """NPS score of an export row: an integer 0..10, or None.

    The score is read only from the columns of the NPS question, in all of its versions. Rows of the
    other export files (receipts, long-format answers with a generic ``response`` column, events)
    have no such columns and never yield a score. A cell holds a number or "number - label"; only a
    leading integer from 0 to 10 is an answer.
    """
    for col in nps_question_columns(row, nps_question):
        val = row.get(col)
        if val in (None, '', 'NaN') or isinstance(val, bool):
            continue
        if isinstance(val, float):
            if val != val:  # NaN
                continue
            score = int(val)
        elif isinstance(val, int):
            score = val
        elif isinstance(val, str):
            m = re.match(r'\s*(\d+)', val)
            if not m:
                return None
            score = int(m.group(1))
        else:
            continue
        return score if 0 <= score <= 10 else None
    return None


def answered_question(row, questions):
    """The first of the question texts that has an answer in the row, or None."""
    for question in questions:
        if extract_score(row, question) is not None:
            return question
    return None


def survey_questions(config):
    """Question texts of a language: the series question first, then the one-off survey question."""
    return [config['nps_question']] + ([config['oneoff_question']] if config.get('oneoff_question') else [])


def has_nps_question_columns(fieldnames):
    """True for a CSV file of the export that carries NPS question columns (``answer_combined_*.csv``)."""
    header = {name: '' for name in (fieldnames or [])}
    return any(nps_question_columns(header, survey_questions(config)) for config in NPS_SURVEYS.values())


def rows_from_csv(raw):
    """Rows of one CSV file of an Intercom export; an empty list for files without NPS question columns."""
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8', errors='replace')))
    if reader.fieldnames is None or not has_nps_question_columns(reader.fieldnames):
        return []
    return list(reader)


def oneoff_receipt_ids(raw):
    """``receipt_id`` values of a receipt file of the export whose ``content_title`` is a one-off NPS survey.

    Other files of the export have no ``receipt_id`` + ``content_title`` columns and give an empty set.
    """
    reader = csv.reader(io.StringIO(raw.decode('utf-8', errors='replace')))
    header = next(reader, None) or []
    if 'receipt_id' not in header or 'content_title' not in header:
        return set()
    titles = {config['oneoff_title'] for config in NPS_SURVEYS.values() if config.get('oneoff_title')}
    id_at, title_at = header.index('receipt_id'), header.index('content_title')
    width = max(id_at, title_at)
    return {row[id_at] for row in reader if len(row) > width and row[title_at] in titles}


def rows_from_archive(content):
    """Read an Intercom export archive (gzip, ZIP with CSV files, or a plain CSV).

    Returns ``(rows, oneoff_receipt_ids)``: the rows of the files that can hold NPS answers (the other
    files — receipts, events, long-format answers — are skipped by their header, so no row of another
    file is ever counted, in any mode) and the receipt ids of the one-off NPS surveys taken from the
    receipt file (see ``oneoff_receipt_ids``).
    """
    def read(raw):
        return rows_from_csv(raw), oneoff_receipt_ids(raw)

    if content[:2] == b'\x1f\x8b':
        with gzip.GzipFile(fileobj=io.BytesIO(content)) as gz:
            return read(gz.read())
    if content[:2] == b'PK':
        rows, receipt_ids = [], set()
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            for fname in zf.namelist():
                if fname.endswith('.csv'):
                    with zf.open(fname) as f:
                        part_rows, part_ids = read(f.read())
                    rows.extend(part_rows)
                    receipt_ids |= part_ids
        return rows, receipt_ids
    return read(content)


def survey_answers(data, oneoff_receipt_ids=()):
    """Survey answers of all configured languages from export rows.

    A row counts once, for the language whose question it answers, and only when it holds an NPS score.
    An answer to the one-off survey question counts only when ``oneoff_receipt_ids`` names its receipt:
    other surveys share that question text. The series question needs no such proof.
    The date is ``received_at``, the time the survey was sent; a row without it is skipped, since it
    cannot be assigned to a month. Rows are deduplicated by ``receipt_id``: the windows of a long date
    range and their boundaries can both carry the same answer.
    """
    answers, seen = [], set()
    oneoff_receipts = frozenset(oneoff_receipt_ids or ())
    has_series = any('series_name' in row for row in data)
    has_survey_name = any('survey_name' in row for row in data)
    for lang_code, config in NPS_SURVEYS.items():
        pattern = re.compile(config['survey_name_pattern'])
        oneoff_question = config.get('oneoff_question')
        questions = survey_questions(config)
        found = undated = unnamed = 0
        for row in data:
            # Filter by series and survey name when the export carries these columns (current exports do not)
            if has_series and row.get('series_name', '') != config['series_name']:
                continue
            if has_survey_name and not pattern.match(str(row.get('survey_name', ''))):
                continue

            question = answered_question(row, questions)
            if question is None:
                continue
            receipt_id = (row.get('receipt_id') or '').strip()
            if question == oneoff_question and receipt_id not in oneoff_receipts:
                unnamed += 1
                continue
            score = extract_score(row, question)
            if receipt_id:
                if receipt_id in seen:
                    continue
                seen.add(receipt_id)

            received_at = parse_datetime(row.get('received_at'))
            if received_at is None:
                undated += 1
                continue

            found += 1
            answers.append({
                'user_uuid': str(row.get('user_id') or row.get('user_external_id') or row.get('contact_id') or ''),
                'user_name': str(row.get('name') or row.get('user_name') or ''),
                'user_email': str(row.get('email') or row.get('user_email') or ''),
                'country': config['country_code'],
                'date': received_at,
                'score': score,
                'review': None,
                'source': 'survey',
            })
        logging.info(f"{lang_code}: {found} survey answers; rows without received_at skipped: {undated}; "
                     f"one-off answers without a named receipt skipped: {unnamed}")
    return answers


def group_by_country(answers):
    """Answers grouped by country code — the element shape FetchIntercomData emits."""
    groups = {}
    for answer in answers:
        groups.setdefault(answer['country'], []).append(answer)
    return groups


def period_key(dt, period_type='monthly'):
    """Period label of a datetime: YYYY-MM, or YYYY-Qn for quarterly periods."""
    if period_type == 'quarterly':
        return f"{dt.year}-Q{(dt.month - 1) // 3 + 1}"
    return dt.strftime('%Y-%m')


def whole_months(start_date, end_date):
    """Months (YYYY-MM) that the half-open date range [start_date, end_date) covers from first to last day."""
    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)
    months, first = [], start.replace(day=1)
    while first < end:
        last = (first.replace(day=28) + timedelta(days=4)).replace(day=1)  # first day of the next month
        if first >= start and last <= end:
            months.append(first.strftime('%Y-%m'))
        first = last
    return months


def split_into_windows(start_date, end_date, max_days=EXPORT_WINDOW_DAYS):
    """Split the half-open date range [start_date, end_date) into consecutive export windows.

    Intercom exports at most 90 days per job. The windows tile the range without gaps; a range that
    fits one job is returned as a single window. Dates are YYYY-MM-DD strings.
    """
    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)
    if end <= start:
        raise ValueError(f"end_date must be after start_date, got {start_date} .. {end_date}")
    windows, current = [], start
    while current < end:
        window_end = min(current + timedelta(days=max_days), end)
        windows.append((current.isoformat(), window_end.isoformat()))
        current = window_end
    return windows


def nps_rows(results, period_type='monthly', run_period=None, months=None):
    """NPS rows (month, country, total, promoters, neutral, detractors) from survey answers.

    Only survey answers with a score and a date count. ``run_period`` keeps one period (the regular
    monthly job), ``months`` keeps the given months (a date-range job); without either every period
    of the data is kept (debug mode).
    """
    scores = {}
    for result in results:
        if result.get('source', 'survey') == 'chat':
            continue
        date_obj, score = result.get('date'), result.get('score')
        if date_obj is None or score is None:
            continue
        if months is not None and date_obj.strftime('%Y-%m') not in months:
            continue
        period = period_key(date_obj, period_type)
        if run_period and period != run_period:
            continue
        scores.setdefault((period, result.get('country', '')), []).append(score)

    rows = []
    for (period, country), values in sorted(scores.items()):
        promoters = sum(1 for s in values if s >= 9)
        detractors = sum(1 for s in values if s <= 6)
        rows.append({
            'month': period,
            'country': country,
            'total': len(values),
            'promoters': promoters,
            'neutral': len(values) - promoters - detractors,
            'detractors': detractors,
        })
    return rows


def format_reviews(results):
    """Rows for the review sheet: answers and chat replies that have a score or a text."""
    reviews = []
    for result in results:
        date_obj = result.get('date')
        score = result.get('score')
        if date_obj is None or not (result.get('review') or score is not None):
            continue
        year = date_obj.year
        quarter = (date_obj.month - 1) // 3 + 1
        reviews.append(beam.Row(
            user_uuid=str(result.get('user_uuid', '')),
            user_name=str(result.get('user_name', '')),
            user_email=str(result.get('user_email', '')),
            country=result.get('country', ''),
            date=date_obj.strftime('%Y-%m-%d'),
            quarter=f"{year} Q{quarter}",
            score=int(score) if score is not None else 0,
            review=str(result.get('review', '')),
            category=str(result.get('category', ''))
        ))
    return reviews


def date_to_unix(date_str):
    """Converts a YYYY-MM-DD date string (a UTC day start) to Unix timestamp."""
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def calculate_period_dates(period_type='monthly', period_offset=1):
    """Calculates the start and end dates for the specified period."""
    today = date.today()
    
    if period_type == 'monthly':
        current_month = today.replace(day=1)
        for _ in range(period_offset):
            current_month = (current_month - timedelta(days=1)).replace(day=1)
        
        start_date = current_month
        if current_month.month == 12:
            end_date = current_month.replace(year=current_month.year + 1, month=1)
        else:
            end_date = current_month.replace(month=current_month.month + 1)
            
    elif period_type == 'quarterly':
        current_quarter = ((today.month - 1) // 3) + 1
        current_year = today.year
        
        for _ in range(period_offset):
            current_quarter -= 1
            if current_quarter < 1:
                current_quarter = 4
                current_year -= 1
        
        start_month = (current_quarter - 1) * 3 + 1
        start_date = date(current_year, start_month, 1)
        
        end_month = start_month + 2
        if end_month > 12:
            end_date = date(current_year + 1, end_month - 12 + 1, 1)
        else:
            end_date = date(current_year, end_month + 1, 1)
    
    else:
        raise ValueError(f"Unsupported period_type: {period_type}")
    
    start_date_str = start_date.strftime('%Y-%m-%d')
    end_date_str = end_date.strftime('%Y-%m-%d')
    
    logging.info(f"Requesting data for {period_type} period: from {start_date_str} to {end_date_str}")
    return start_date_str, end_date_str


def parse_datetime(value):
    """Parse a variety of timestamp representations without pandas.

    Supported inputs:
        * Unix epoch seconds or milliseconds (int / float)
        * ISO-8601 strings with or without fractional seconds / trailing "Z"

    Returns a naive ``datetime`` in UTC or ``None`` if parsing fails.
    """
    # --- Missing values -----------------------------------------------------
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None

    def _utc(dt):
        return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo is not None else dt

    # --- Numeric epoch ------------------------------------------------------
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        ts = float(value)
        # Milliseconds → seconds heuristic
        if ts > 1e12:
            ts /= 1000.0
        try:
            return _utc(datetime.fromtimestamp(ts, tz=timezone.utc))
        except Exception:
            pass

    # --- ISO-8601 strings ---------------------------------------------------
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None

        # Fast path using stdlib (Python ≥3.11)
        try:
            return _utc(datetime.fromisoformat(value.rstrip("Z")))
        except Exception:
            pass

        # Fallback: manual regex-based parse for common shapes
        iso_regex = r'^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d+)?'
        m = re.match(iso_regex, value.rstrip("Z"))
        if m:
            fmt = "%Y-%m-%d %H:%M:%S" + (".%f" if m.group(3) else "")
            try:
                return datetime.strptime(value[:len(m.group(0))], fmt)
            except Exception:
                pass

    # Could not parse
    return None


class IntercomExportError(RuntimeError):
    """Intercom content data export failed. The pipeline stops instead of writing an incomplete month."""


class IntercomRateLimitError(IntercomExportError):
    """Intercom refused an export job because of its limit on active export jobs (HTTP 429/420)."""


class IntercomService:
    """Service wrapper for Intercom API interactions with improved error handling."""

    def __init__(self, api_key):
        self.api_key = api_key
        self.headers = {
            "Authorization": f"Bearer {api_key}",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Intercom-Version": "2.7"
        }
        self.base_url = "https://api.intercom.io"

    def _make_request_with_retry(self, method, url, retry_rate_limit=True, **kwargs):
        """Makes HTTP request with retry logic; returns the response, even when it is not a 2xx.

        Network errors are retried with backoff. A 429 is waited out (Retry-After) up to MAX_RETRIES
        times, unless retry_rate_limit is False: a request that adds to the limit is not repeated.
        """
        response = None
        for attempt in range(MAX_RETRIES):
            try:
                response = requests.request(method, url, timeout=120, **kwargs)
            except requests.exceptions.RequestException as e:
                logging.warning(f"Request attempt {attempt + 1} failed: {e}")
                if attempt == MAX_RETRIES - 1:
                    raise
                time.sleep(2 ** attempt)
                continue

            if response.status_code in (429, 420) and not retry_rate_limit:
                raise IntercomRateLimitError(
                    f"Intercom rate limit (HTTP {response.status_code}) on {method} {url}: stopping without retries"
                )
            if response.status_code == 429:  # Rate limit
                try:
                    wait_time = int(response.headers.get('Retry-After', 60))
                except ValueError:
                    wait_time = 60
                logging.warning(f"Rate limited, waiting {wait_time} seconds")
                time.sleep(wait_time)
                continue
            return response
        return response

    def create_export_job(self, start_date, end_date):
        """Creates an export job for [start_date, end_date]; a rate limit stops the pipeline at once."""
        endpoint = f"{self.base_url}/export/content/data"
        payload = {
            "created_at_after": date_to_unix(start_date),
            "created_at_before": date_to_unix(end_date)
        }

        response = self._make_request_with_retry(
            'POST', endpoint, retry_rate_limit=False, headers=self.headers, json=payload
        )

        if response.status_code in (200, 201):
            result = response.json()
            if 'job_identifier' in result:
                return result['job_identifier']
            raise IntercomExportError("No 'job_identifier' found in the Intercom export response")
        raise IntercomExportError(
            f"Cannot create Intercom export job for {start_date}..{end_date}: "
            f"HTTP {response.status_code} {response.text[:300]}"
        )

    def check_export_status(self, job_id):
        """Checks the status of an export job."""
        endpoint = f"{self.base_url}/export/content/data/{job_id}"
        response = self._make_request_with_retry('GET', endpoint, headers=self.headers)

        if response.status_code == 200:
            return response.json()
        raise IntercomExportError(
            f"Error while checking export job {job_id}: HTTP {response.status_code} {response.text[:300]}"
        )

    def download_export_results(self, download_url):
        """Download Intercom export and return ``(rows, oneoff_receipt_ids)``.

        Supports GZIP-compressed CSV, ZIP archives with one or more CSVs and
        plain CSV payloads. Uses only the Python standard library, avoiding
        pandas to stay compatible with Apache Beam environments. Only the CSV
        files with NPS question columns and the receipt file are kept
        (see rows_from_archive).
        """
        download_headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Accept": "application/octet-stream"
        }

        response = self._make_request_with_retry('GET', download_url, headers=download_headers)
        if response.status_code != 200:
            raise IntercomExportError(f"Error while downloading Intercom export: HTTP {response.status_code}")

        try:
            return rows_from_archive(response.content)
        except Exception as e:
            raise IntercomExportError(f"Error processing Intercom export file: {e}") from e

    def export_window(self, window_start, window_end):
        """Rows of one export job for [window_start, window_end] and the receipt ids of the one-off
        surveys; a window without data gives an empty list."""
        logging.info(f"Creating export job for data from {window_start} to {window_end}...")

        job_id = self.create_export_job(window_start, window_end)
        logging.info(f"Export job created. ID: {job_id}")

        # Wait for job completion
        for attempt in range(EXPORT_POLL_ATTEMPTS):
            status_info = self.check_export_status(job_id)

            state = status_info.get('status', 'unknown')
            logging.info(f"Status: {state.upper()}")

            if state == 'completed':
                download_url = status_info.get('download_url')
                if not download_url:
                    raise IntercomExportError("Error: 'download_url' is missing in the export job response")

                logging.info("Downloading and processing data...")
                rows, oneoff_receipt_ids = self.download_export_results(download_url)
                logging.info(f"Loaded {len(rows)} rows with NPS question columns, "
                             f"{len(oneoff_receipt_ids)} receipts of the one-off surveys")
                return rows, oneoff_receipt_ids

            if state == 'no_data':
                logging.warning(f"Export job {job_id}: no data for {window_start} .. {window_end}")
                return [], set()

            if state in ('failed', 'canceled'):
                raise IntercomExportError(f"Export job {job_id} {state}: {status_info.get('message', 'unspecified')}")

            time.sleep(EXPORT_POLL_SECONDS)

        raise IntercomExportError(
            f"Export job {job_id} did not complete within {EXPORT_POLL_ATTEMPTS * EXPORT_POLL_SECONDS} seconds"
        )

    def get_nps_data(self, start_date, end_date):
        """Rows of the Intercom content data export for the half-open range [start_date, end_date) and
        the receipt ids of the one-off surveys: ``(rows, oneoff_receipt_ids)``.

        One export job covers at most 90 days, so a longer range is fetched window by window — one
        job at a time — and the parts are merged.
        """
        rows, oneoff_receipt_ids = [], set()
        windows = split_into_windows(start_date, end_date)
        for number, (window_start, window_end) in enumerate(windows, 1):
            logging.info(f"Export window {number}/{len(windows)}: {window_start} .. {window_end}")
            part_rows, part_ids = self.export_window(window_start, window_end)
            rows.extend(part_rows)
            oneoff_receipt_ids |= part_ids
        return rows, oneoff_receipt_ids

    def get_nps_chat_reviews(self, start_date, end_date):
        """Fetches user replies to NPS follow-up chats for the given period.

        The function scans all conversations updated since *start_date*, filters
        those whose starter/admin message matches one of the language-specific
        NPS follow-up chat templates and harvests user replies (conversation
        parts authored by a contact of type "user").

        Returns
        -------
        List[dict]
            Each dict contains the same keys as survey rows expected by the
            pipeline, plus ``category`` and ``source`` fields.
        """
        start_ts = date_to_unix(start_date)
        end_ts = date_to_unix(end_date)

        logging.info(f"Fetching conversations updated between {start_date} and {end_date} ...")

        # Conversations search payload – filter by updated_at range to minimise pages.
        base_search_url = f"{self.base_url}/conversations/search"

        search_body = {
            "query": {
                "operator": "AND",
                "value": [
                    {
                        "field": "updated_at",
                        "operator": ">",
                        "value": str(start_ts)
                    },
                    {
                        "field": "updated_at",
                        "operator": "<",
                        "value": str(end_ts)
                    }
                ]
            },
            "pagination": {
                "per_page": 150
            }
        }

        all_results = []
        has_more = True
        while has_more:
            response = self._make_request_with_retry('POST', base_search_url, headers=self.headers, json=search_body)
            if response.status_code != 200:
                logging.error(f"Failed to search conversations: {response.status_code} – {response.text[:200]}")
                break

            payload = response.json()
            conversations = payload.get('conversations', [])
            logging.info(f"Scanning {len(conversations)} conversations page ...")

            for conv in conversations:
                created_at = conv.get('created_at') or 0
                # Skip conversations outside the requested bounds
                if created_at < start_ts or created_at >= end_ts:
                    continue

                conv_id = conv.get('id')
                if not conv_id:
                    continue

                # Retrieve full conversation details to access body & parts
                detail_resp = self._make_request_with_retry('GET', f"{self.base_url}/conversations/{conv_id}", headers=self.headers)
                if detail_resp.status_code != 200:
                    logging.warning(f"Could not fetch conversation {conv_id}: {detail_resp.status_code}")
                    continue
                conv_detail = detail_resp.json()

                # Extract the starter/admin message body (HTML) – resides under source.body
                body_html = conv_detail.get('source', {}).get('body', '') or ''
                body_plain = re.sub('<[^<]+?>', '', body_html)

                matched_lang = None
                matched_cat = None
                for lang, cat_map in NPS_CHAT_PATTERNS.items():
                    for cat, pattern in cat_map.items():
                        try:
                            if re.search(pattern, body_plain, re.IGNORECASE):
                                matched_lang = lang
                                matched_cat = cat
                                break
                        except re.error as e:
                            logging.error(f"Invalid regex '{pattern}' – {e}")
                    if matched_lang:
                        break

                # Skip if conversation is not an NPS follow-up chat
                if not matched_lang or not matched_cat:
                    continue

                score_value = CHAT_CATEGORY_SCORE.get(matched_cat)
                config = NPS_SURVEYS.get(matched_lang)
                country_code = config['country_code'] if config else ''

                # Collect user replies – both the initial inbound message (if any) and
                # subsequent conversation parts authored by the user.
                replies = []

                # 1️⃣ Initial user reply (if any) resides in conversation_parts as
                #     the first part authored by the user – we do not rely on
                #     deprecated "conversation_message" field anymore.
                parts_container = conv_detail.get('conversation_parts', {})
                parts = parts_container.get('conversation_parts', []) if isinstance(parts_container, dict) else []
                for part in parts:
                    author = part.get('author', {})
                    if author.get('type') == 'user':
                        body = part.get('body', '')
                        body_plain = re.sub('<[^<]+?>', '', body).strip()
                        if body_plain:
                            replies.append({
                                'created_at': part.get('created_at'),
                                'author': author,
                                'text': body_plain,
                            })

                for rep in replies:
                    created_dt = datetime.fromtimestamp(rep['created_at']) if rep['created_at'] else datetime.now()
                    all_results.append({
                        'user_uuid': str(rep['author'].get('id', '')),
                        'user_name': str(rep['author'].get('name', '')),
                        'user_email': str(rep['author'].get('email', '')),
                        'country': country_code,
                        'date': created_dt,
                        'score': score_value,
                        'review': rep['text'],
                        'category': matched_cat,
                        'source': 'chat',
                    })

            # Pagination – cursor based; "pages.next" returns the next cursor value.
            next_cursor = payload.get('pages', {}).get('next')
            if next_cursor:
                search_body["pagination"] = {
                    "per_page": 150,
                    "starting_after": next_cursor
                }
                has_more = True
            else:
                has_more = False

        logging.info(f"Collected {len(all_results)} chat reviews")
        return all_results


class FetchIntercomData(beam.DoFn):
    """DoFn that fetches the Intercom export and emits survey answers grouped by country.

    Only rows with an NPS score reach the output (survey_answers); rows of the other export files are
    dropped when the archive is read, except for the receipt ids of the one-off surveys.
    """

    def __init__(self, api_key, start_date, end_date):
        self.api_key = api_key
        self.start_date = start_date
        self.end_date = end_date

    def process(self, _):
        intercom_service = IntercomService(self.api_key)
        data, oneoff_receipt_ids = intercom_service.get_nps_data(self.start_date, self.end_date)

        if not data:
            logging.warning("The Intercom export has no rows with NPS question columns")
            return

        logging.info(f"Loaded {len(data)} rows with NPS question columns, "
                     f"{len(oneoff_receipt_ids)} receipts of the one-off surveys")

        for country_code, results in group_by_country(survey_answers(data, oneoff_receipt_ids)).items():
            yield {
                'region': country_code,
                'results': results
            }


class FetchNPSChatReviews(beam.DoFn):
    """DoFn that fetches NPS follow-up chat replies and groups them by language."""

    def __init__(self, api_key, start_date, end_date):
        self.api_key = api_key
        self.start_date = start_date
        self.end_date = end_date

    def process(self, _):
        intercom_service = IntercomService(self.api_key)
        data = intercom_service.get_nps_chat_reviews(self.start_date, self.end_date)

        if not data:
            logging.warning("No chat reviews retrieved from Intercom")
            return

        # Organise into language (by country) bucket to match FetchIntercomData output
        bucket = {}
        for row in data:
            country = row.get('country', '')
            if not country:
                continue
            bucket.setdefault(country, []).append(row)

        for country_code, rows in bucket.items():
            yield {
                'region': country_code,
                'results': rows
            }


class CalculateNPS(beam.DoFn):
    """DoFn that calculates the NPS metric and formats reviews.

    The period is taken from the answer date (``received_at``). ``run_period`` keeps one period for
    the regular monthly job, ``months`` keeps the whole months of a date-range job; without either
    every period of the data is aggregated (debug mode).
    """

    def __init__(self, period_type='monthly', run_period=None, months=None):
        self.period_type = period_type
        self.run_period = run_period
        self.months = sorted(months) if months is not None else None

    def process(self, element):
        region = element['region']
        results = element['results']

        if not results:
            logging.warning(f"No data to process for region {region}")
            return

        logging.info(f"Received {len(results)} results to process for region {region}")

        nps_results = [
            beam.Row(**row) for row in nps_rows(results, self.period_type, self.run_period, self.months)
        ]
        reviews = format_reviews(results)

        logging.info(f"Calculated NPS for {len(nps_results)} periods in region {region}")
        logging.info(f"Found {len(reviews)} reviews in region {region}")

        # Debug: show a preview of the first 10 reviews for easier troubleshooting
        if reviews:
            sample = reviews[:10]
            # Convert Beam Row objects to plain dicts for better readability in logs
            sample_pretty = [r._asdict() if hasattr(r, "_asdict") else dict(r) if isinstance(r, dict) else str(r) for r in sample]
            logging.info(
                "===== SAMPLE REVIEWS (first %d of %d) =====", len(sample_pretty), len(reviews)
            )
            for idx, review in enumerate(sample_pretty, 1):
                logging.info("SAMPLE_REVIEW_%02d: %s", idx, json.dumps(review, ensure_ascii=False, default=str))

        # Return NPS results and reviews
        for nps_result in nps_results:
            yield ('nps', nps_result)
        
        for review in reviews:
            yield ('review', review)


def write_to_sheets(reviews, spreadsheet_id, spreadsheet_name='NPS Data', credentials_path=None):
    """Writes reviews data to Google Sheets with improved error handling."""
    
    if not reviews:
        logging.warning("Empty reviews list – nothing to write to Google Sheets")
        return None
        
    logging.info(f"Starting to write {len(reviews)} reviews to Google Sheets (ID: {spreadsheet_id})")
    
    # Authenticate
    try:
        if credentials_path:
            logging.info(f"Using service-account credentials from file: {credentials_path}")
            credentials = service_account.Credentials.from_service_account_file(
                credentials_path, 
                scopes=['https://www.googleapis.com/auth/spreadsheets']
            )
        else:
            logging.info("Using Application Default Credentials")
            logging.warning("IMPORTANT: Dataflow's default service account may not have Google Sheets API access. "
                          "Consider using --credentials_path with a service account that has 'Google Sheets API' enabled.")
            credentials, _ = google.auth.default(
                scopes=['https://www.googleapis.com/auth/spreadsheets']
            )
        
        service = build('sheets', 'v4', credentials=credentials)
    except Exception as e:
        logging.error(f"Failed to authenticate with Google Sheets: {e}")
        logging.error("If using Dataflow, ensure your service account has Google Sheets API permissions "
                     "or use --credentials_path parameter")
        return None
    
    try:
        # Get list of existing sheets
        sheet_metadata = service.spreadsheets().get(spreadsheetId=spreadsheet_id).execute()
        sheets = sheet_metadata.get('sheets', '')
        
        # Check if the "NPS Reviews" sheet already exists
        reviews_sheet_id = None
        for sheet in sheets:
            if sheet['properties']['title'] == 'NPS Reviews':
                reviews_sheet_id = sheet['properties']['sheetId']
                break
        
        # Create the sheet if it does not exist
        if not reviews_sheet_id:
            logging.info("'NPS Reviews' sheet not found, creating a new one")
            body = {
                'requests': [{
                    'addSheet': {
                        'properties': {
                            'title': 'NPS Reviews',
                            'gridProperties': {
                                'rowCount': 2000,
                                'columnCount': 9
                            }
                        }
                    }
                }]
            }
            response = service.spreadsheets().batchUpdate(
                spreadsheetId=spreadsheet_id,
                body=body
            ).execute()
            
            # Add headers
            service.spreadsheets().values().update(
                spreadsheetId=spreadsheet_id,
                range='NPS Reviews!A1:I1',
                valueInputOption='RAW',
                body={
                    'values': [['user_uuid', 'user_name', 'user_email', 'country', 'date', 'quarter', 'score', 'review', 'category']]
                }
            ).execute()
            logging.info("Created a new sheet and added headers")
        else:
            logging.info("Found existing sheet 'NPS Reviews'")
        
        # Get the number of existing rows
        response = service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id,
            range='NPS Reviews!A:A'
        ).execute()
        values = response.get('values', [])
        next_row = len(values) + 1
        logging.info(f"Detected {next_row-1} existing rows, starting to write from row {next_row}")
        
        # Format data for upload
        review_values = []
        for review in reviews:
            if hasattr(review, '_asdict'):
                review_dict = review._asdict()
            else:
                review_dict = review
                
            review_values.append([
                review_dict.get('user_uuid', ''),
                review_dict.get('user_name', ''),
                review_dict.get('user_email', ''),
                review_dict.get('country', ''),
                review_dict.get('date', ''),
                review_dict.get('quarter', ''),
                str(review_dict.get('score', 0)),
                review_dict.get('review', ''),
                review_dict.get('category', '')
            ])
        
        # Write data in batches
        total_written = 0
        results = []
        
        for i in range(0, len(review_values), BATCH_SIZE):
            batch = review_values[i:i + BATCH_SIZE]
            current_row = next_row + i
            
            logging.info(f"Writing batch {i//BATCH_SIZE + 1} of {len(batch)} reviews starting from row {current_row}")
            
            body = {'values': batch}
            try:
                result = service.spreadsheets().values().update(
                    spreadsheetId=spreadsheet_id,
                    range=f'NPS Reviews!A{current_row}',
                    valueInputOption='RAW',
                    body=body
                ).execute()
                
                updated_rows = result.get('updatedRows', 0)
                total_written += updated_rows
                results.append(result)
                
                logging.info(f"Successfully wrote {updated_rows} rows for batch {i//BATCH_SIZE + 1}")
            except Exception as e:
                logging.error(f"Error while writing batch {i//BATCH_SIZE + 1}: {str(e)}")
        
        logging.info(f"Total of {total_written} reviews written to Google Sheets out of {len(review_values)} passed")
        return results
        
    except Exception as e:
        logging.error(f"Error in Google Sheets operations: {e}")
        return None


class WriteReviewsToSheets(beam.DoFn):
    """DoFn that writes reviews into Google Sheets with batching."""
    
    def __init__(self, spreadsheet_id, credentials_path=None):
        self.spreadsheet_id = spreadsheet_id
        self.credentials_path = credentials_path

    def process(self, _, reviews_as_list):
        if not reviews_as_list:
            logging.warning("Empty reviews list – nothing to write")
            return
            
        try:
            logging.info(f"{len(reviews_as_list)} reviews were passed to the Google Sheets write function")
            
            results = write_to_sheets(
                reviews_as_list, 
                self.spreadsheet_id, 
                credentials_path=self.credentials_path
            )
            
            if results:
                total_written = sum(result.get('updatedRows', 0) for result in results)
                logging.info(f"Total of {total_written} reviews written to Google Sheets out of {len(reviews_as_list)} passed")
                yield {'status': 'success', 'written_reviews': total_written}
            else:
                logging.warning("Write to Google Sheets skipped, empty result")
                yield {'status': 'no_data', 'written_reviews': 0}
                
        except Exception as e:
            error_message = str(e)
            logging.error(f"Error writing to Google Sheets: {error_message}")
            yield {'status': 'error', 'error': error_message}


def period_selection(start_date, end_date, date_range, debug_mode, period_type='monthly'):
    """Period settings of a run: (run_period, months) for CalculateNPS.

    * Regular job (no date range): ``run_period`` is the period of start_date, the export covers
      start_date..end_date — one period back by default.
    * Date range (start_date and end_date are given): ``months`` lists every whole month of
      [start_date, end_date). A month that the range cuts is not reported, so a range never writes
      a partial month next to the full one of the monthly job.
    * Debug: no period filter at all — every period of the export is aggregated.
    """
    if debug_mode:
        return None, None
    if date_range:
        months = whole_months(start_date, end_date)
        if not months:
            raise ValueError(
                f"The date range {start_date}..{end_date} does not cover a whole month; "
                "nothing would be reported. Set the dates to month starts."
            )
        return None, months
    return period_key(datetime.strptime(start_date, "%Y-%m-%d"), period_type), None


def run(argv=None):
    """Entry point for the NPS Dataflow pipeline."""

    parser = argparse.ArgumentParser()
    parser.add_argument('--api_key', required=True, help='Intercom API key')
    parser.add_argument('--target_table', required=True, help='BigQuery table for NPS data (project:dataset.table)')
    parser.add_argument('--spreadsheet_id', default='',
                        help='Google Spreadsheet ID for reviews; leave empty to skip Google Sheets')

    parser.add_argument('--period_type', default='monthly', choices=['monthly', 'quarterly'],
                        help='Collection period type: monthly or quarterly')
    parser.add_argument('--period_offset', type=int, default=1,
                        help='How many periods back to collect (1 = previous period)')

    parser.add_argument('--fetch_chat_reviews', default='true', choices=['true', 'false'],
                        help="Search Intercom conversations for replies to NPS follow-up chats "
                             "(they go to the review sheet); 'false' = surveys only")

    parser.add_argument('--credentials_path', help='Path to service account credentials file for Google Sheets')

    parser.add_argument('--debug', type=str, default='false', choices=['true', 'false'],
                        help='Enable debug mode (aggregate every period of the export, no period filter)')

    parser.add_argument('--start_date',
                        help='Start date in format YYYY-MM-DD (UTC). With --end_date: date range mode, '
                             'every whole month of the range is reported')
    parser.add_argument('--end_date',
                        help='End date in format YYYY-MM-DD (UTC, exclusive); use together with --start_date')

    known_args, pipeline_args = parser.parse_known_args(argv)
    pipeline_options = PipelineOptions(pipeline_args)
    pipeline_options.view_as(SetupOptions).save_main_session = True

    debug_mode = known_args.debug == 'true'
    fetch_chat_reviews = known_args.fetch_chat_reviews == 'true'
    date_range = known_args.start_date is not None or known_args.end_date is not None
    if date_range and not (known_args.start_date and known_args.end_date):
        parser.error('--start_date and --end_date must be given together')

    if date_range:
        start_date, end_date = known_args.start_date, known_args.end_date
        for value in (start_date, end_date):
            try:
                datetime.strptime(value, "%Y-%m-%d")
            except ValueError:
                parser.error(f'Dates must be in YYYY-MM-DD format, got {value!r}')
    else:
        start_date, end_date = calculate_period_dates(
            known_args.period_type,
            known_args.period_offset
        )

    run_period, months = period_selection(
        start_date, end_date, date_range, debug_mode, known_args.period_type
    )

    logging.info(
        f"Starting NPS pipeline: {'date range' if date_range else known_args.period_type + ' job'} "
        f"{start_date}..{end_date}, period {run_period or ('months ' + ', '.join(months) if months else 'debug mode')}"
    )

    with beam.Pipeline(options=pipeline_options) as p:
        # Create a dummy input element to kick off the pipeline
        dummy_input = p | "Create Dummy Input" >> beam.Create([None])

        # Fetch survey answers from the Intercom export ----------------------------
        intercom_data = dummy_input | "Fetch Survey Data" >> beam.ParDo(
            FetchIntercomData(
                known_args.api_key,
                start_date,
                end_date
            )
        )

        # Fetch NPS follow-up chat replies (optional) ------------------------------
        sources = [intercom_data]
        if fetch_chat_reviews:
            sources.append(dummy_input | "Fetch Chat Reviews" >> beam.ParDo(
                FetchNPSChatReviews(
                    known_args.api_key,
                    start_date,
                    end_date
                )
            ))
        else:
            logging.info("Chat review search is off (fetch_chat_reviews=false)")

        # Combine survey and chat data for downstream processing
        combined_data = sources | "Merge Survey & Chat" >> beam.Flatten()

        # Calculate NPS (survey only) and format reviews (both) --------------------
        nps_and_reviews = combined_data | "Calculate NPS" >> beam.ParDo(
            CalculateNPS(
                period_type=known_args.period_type,
                run_period=run_period,
                months=months
            )
        )

        # Split NPS aggregates and review rows
        nps_data, reviews_data = nps_and_reviews | "Split NPS and Reviews" >> beam.Partition(
            lambda elem, _: 0 if elem[0] == 'nps' else 1, 2
        )

        # Format NPS data for BigQuery
        nps_for_bq = nps_data | "Format NPS for BigQuery" >> beam.Map(
            lambda elem: elem[1]._asdict() if hasattr(elem[1], '_asdict') else elem[1]
        )

        # Write NPS data to BigQuery
        nps_for_bq | "Write NPS to BigQuery" >> WriteToBigQuery(
            known_args.target_table,
            schema=NPS_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
        )

        if not known_args.spreadsheet_id:
            logging.info("Google Sheets write is off (spreadsheet_id is empty)")
            return

        # Format reviews for Google Sheets
        reviews_for_sheets = reviews_data | "Format Reviews for Sheets" >> beam.Map(lambda x: x[1])

        # Collect all reviews into a single list
        reviews_as_list = reviews_for_sheets | "Collect Reviews" >> beam.combiners.ToList()

        # Write reviews to Google Sheets
        sheets_result = dummy_input | "Write Reviews to Sheets" >> beam.ParDo(
            WriteReviewsToSheets(
                known_args.spreadsheet_id,
                known_args.credentials_path
            ),
            reviews_as_list=beam.pvalue.AsSingleton(reviews_as_list)
        )

        # Log the outcome
        sheets_result | "Log Sheets Result" >> beam.Map(
            lambda result: logging.info(f"Sheets write result: {result}")
        )


if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()
