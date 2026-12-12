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
import html
from datetime import datetime, date, timedelta, timezone

import csv
import math
import google.auth
import google.oauth2.credentials
from google.auth import compute_engine
from google.auth.transport.requests import Request as AuthRequest
from google.oauth2 import service_account
from googleapiclient.discovery import build

from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery


# Размер батча для Google Sheets
BATCH_SIZE = 50
MAX_RETRIES = 3

# Google Sheets: the scope the API accepts, the scope the worker's own token carries, and the layout of the
# review sheet — the code writes exactly the columns the sheet already has.
SHEETS_SCOPES = ['https://www.googleapis.com/auth/spreadsheets']
IAM_CREDENTIALS_API = 'https://iamcredentials.googleapis.com/v1'
REVIEW_SHEET = 'NPS Reviews'
REVIEW_SHEET_COLUMNS = ['user_uuid', 'country', 'date', 'quarter', 'score', 'review']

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
# oneoff_text_question: the free-text question of the same one-off surveys (the series has none).
NPS_SURVEYS = {
    'ENG': {
        'series_name': 'Measure NPS® and follow-up_ENG',
        'survey_name_pattern': r'Q\d+ NPS Survey$',
        'nps_question': 'Thank you for choosing HEALBE! How likely is it that you would recommend HEALBE GoBe to a friend or colleague?',
        'oneoff_question': 'How likely is it that you would recommend HEALBE GoBe to a friend or colleague',
        'oneoff_title': 'NPS_ENG',
        'oneoff_text_question': 'If you have something to share about your GoBe experience, please feel free',
        'country_code': 'US'
    },
    'RU': {
        'series_name': 'Measure NPS® and follow-up_RU',
        'survey_name_pattern': r'Q\d+ NPS Survey RU$',
        'nps_question': 'Спасибо за ваш выбор HEALBE! Пожалуйста, оцените вероятность того, что вы порекомендуете наш продукт друзьям и знакомым',
        'oneoff_question': 'Пожалуйста, оцените вероятность того, что вы порекомендуете наш продукт друзьям и знакомым:',
        'oneoff_title': 'NPS_RU',
        'oneoff_text_question': 'Если Вам есть чем поделиться о своем опыте использования GoBe, мы будем рады обратной связи!',
        'country_code': 'RU'
    },
    'JP': {
        'series_name': 'Measure NPS® and follow-up_JP',
        'survey_name_pattern': r'Q\d+ NPS Survey JP$',
        'nps_question': 'GoBeデバイスを利用いただき、ありがとうございます。友人やご家族のメンバーにGoBeをお勧めしますか？',
        'oneoff_question': '友人やご家族のメンバーにGoBeをお勧めしますか？',
        'oneoff_title': 'NPS_JP',
        'oneoff_text_question': 'GoBeのご利用の体験について共有したいご意見などがございましたら、是非ともお聞かせください。',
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


BRANCH_KINDS = {
    'Thank promoters': 'promoter',
    'Understand critics': 'detractor',
    'Understand passives': 'neutral',
}

# Columns of the export that never hold an answer
SERVICE_COLUMNS = frozenset({
    'receipt_id', 'user_id', 'user_external_id', 'name', 'email', 'company_id', 'company_external_id',
    'created_via', 'received_at', 'completed_at',
})


def branch_kind(title):
    """promoter / neutral / detractor for the title of a follow-up branch message, else None."""
    for start, kind in BRANCH_KINDS.items():
        if (title or '').strip().startswith(start):
            return kind
    return None


class ReceiptIndex:
    """What the receipt file of an export tells about the NPS surveys; ``found`` is False without the file.

    oneoff:   receipt ids of the one-off surveys (NPS_ENG / NPS_RU / NPS_JP)
    surveys:  language -> {receipt_id: receipt} — the NPS survey receipts of the series and of the one-off
              surveys, each with user_id, user_external_id, name, email, received_at and answered
              (the receipt has an answer event)
    branches: receipts of the follow-up branch messages of the series — the chats that carry the
              free-form answers: receipt_id, conversation_id, user, received_at, language, kind, replied
    reply_events: receipt ids with a reply event in one of the export windows (reply_*.csv)
    """

    def __init__(self):
        self.found = False
        self.oneoff = set()
        self.surveys = {lang: {} for lang in NPS_SURVEYS}
        self.branches = []
        self.reply_events = set()

    def merge(self, other):
        """Add the receipts and the reply events of another export window."""
        self.found = self.found or other.found
        self.oneoff |= other.oneoff
        for lang, surveys in other.surveys.items():
            self.surveys[lang].update(surveys)
        self.branches.extend(other.branches)
        self.reply_events |= other.reply_events
        return self


def receipt_index_from_csv(raw):
    """Read the receipt file of an Intercom export into a ReceiptIndex (not found → empty index)."""
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8', errors='replace')))
    fields = reader.fieldnames or []
    if not all(name in fields for name in ('receipt_id', 'content_title', 'series_title')):
        return reply_events_from_csv(raw)
    index = ReceiptIndex()
    index.found = True
    series_lang = {config['series_name']: lang for lang, config in NPS_SURVEYS.items()}
    oneoff_lang = {config['oneoff_title']: lang for lang, config in NPS_SURVEYS.items() if config.get('oneoff_title')}
    patterns = {lang: re.compile(config['survey_name_pattern']) for lang, config in NPS_SURVEYS.items()}

    def value(row, name):
        v = (row.get(name) or '').strip()
        return v or None

    for row in reader:
        title = (row.get('content_title') or '').strip()
        series_title = (row.get('series_title') or '').strip()
        lang = series_lang.get(series_title) or oneoff_lang.get(title)
        receipt_id = value(row, 'receipt_id')
        if lang is None or not receipt_id:
            continue
        answered = bool(value(row, 'first_answer'))
        if title in oneoff_lang or patterns[lang].match(title):
            if title in oneoff_lang:
                index.oneoff.add(receipt_id)
            index.surveys[lang][receipt_id] = {
                'receipt_id': receipt_id,
                'user_id': value(row, 'user_id'),
                'user_external_id': value(row, 'user_external_id'),
                'name': value(row, 'name'),
                'email': value(row, 'email'),
                'received_at': value(row, 'received_at'),
                'answered': answered,
            }
            continue
        kind = branch_kind(title)
        if kind and series_title in series_lang:
            index.branches.append({
                'receipt_id': receipt_id,
                'conversation_id': value(row, 'conversation_id'),
                'user_id': value(row, 'user_id'),
                'user_external_id': value(row, 'user_external_id'),
                'name': value(row, 'name'),
                'email': value(row, 'email'),
                'received_at': value(row, 'received_at'),
                'language': lang,
                'country': NPS_SURVEYS[lang]['country_code'],
                'kind': kind,
                'title': title,
                'replied': bool(value(row, 'first_reply')),
            })
    return index


def reply_events_from_csv(raw):
    """Receipt ids with a reply event from a ``reply_*.csv`` of the export (``replied_at`` is set).

    A receipt row is exported only in the window the message was sent in, and its ``first_reply``
    is filled only when the reply fell into the same window; the reply event is exported in the
    window it happened in. So a reply that comes after the end of the send window is seen only here.
    Any other file gives an empty index.
    """
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8', errors='replace')))
    fields = reader.fieldnames or []
    if 'receipt_id' not in fields or 'replied_at' not in fields:
        return ReceiptIndex()
    index = ReceiptIndex()
    for row in reader:
        receipt_id = (row.get('receipt_id') or '').strip()
        if receipt_id and (row.get('replied_at') or '').strip():
            index.reply_events.add(receipt_id)
    return index


def oneoff_receipt_ids(raw):
    """``receipt_id`` values of a receipt file of the export whose ``content_title`` is a one-off NPS survey."""
    return receipt_index_from_csv(raw).oneoff


def rows_from_archive(content):
    """Read an Intercom export archive (gzip, ZIP with CSV files, or a plain CSV).

    Returns ``(rows, receipts)``: the rows of the files that can hold NPS answers (the other files —
    events, long-format answers — are skipped by their header, so no row of another file is ever
    counted, in any mode) and the ReceiptIndex built from the receipt file and the reply events.
    """
    def read(raw):
        return rows_from_csv(raw), receipt_index_from_csv(raw)

    if content[:2] == b'\x1f\x8b':
        with gzip.GzipFile(fileobj=io.BytesIO(content)) as gz:
            return read(gz.read())
    if content[:2] == b'PK':
        rows, receipts = [], ReceiptIndex()
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            for fname in zf.namelist():
                if fname.endswith('.csv'):
                    with zf.open(fname) as f:
                        part_rows, part_receipts = read(f.read())
                    rows.extend(part_rows)
                    receipts.merge(part_receipts)
        return rows, receipts
    return read(content)


def survey_answers(data, receipts=None):
    """Survey answers of all configured languages from export rows.

    A row counts once, for the language whose question it answers, and only when it holds an NPS score.
    An answer to the one-off survey question counts only when the ReceiptIndex names its receipt
    (``receipts.oneoff``; a plain set of receipt ids is accepted too): other surveys share that
    question text. The series question needs no such proof.
    The date is ``received_at``, the time the survey was sent; a row without it is skipped, since it
    cannot be assigned to a month. Rows are deduplicated by ``receipt_id``: the windows of a long date
    range and their boundaries can both carry the same answer.
    """
    answers, seen = [], set()
    oneoff_receipts = receipts.oneoff if isinstance(receipts, ReceiptIndex) else frozenset(receipts or ())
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
                'receipt_id': receipt_id or None,
            })
        logging.info(f"{lang_code}: {found} survey answers; rows without received_at skipped: {undated}; "
                     f"one-off answers without a named receipt skipped: {unnamed}")
    return answers


def is_question_column(column):
    """True for a column that is one of the configured question texts, with or without a version suffix."""
    for config in NPS_SURVEYS.values():
        for question in survey_questions(config):
            if column == question or column.startswith(question + ' ('):
                return True
    return False


def looks_like_score(value):
    """True for a cell that holds an NPS answer: an integer 0..10, alone or followed by a label."""
    if not isinstance(value, str):
        return False
    m = re.match(r'\s*(\d{1,2})\b', value)
    return bool(m) and 0 <= int(m.group(1)) <= 10


def unnoticed_answers(data, answers, receipts):
    """Answers of NPS survey receipts that the configured question texts did not catch.

    Works only when the export carries a receipt file (``receipts.found``); otherwise returns [].
    Per language it compares the survey receipts that have an answer event with the answers counted,
    and lists the columns of the survey rows without a counted answer that hold an NPS-like value
    outside the configured question columns — the sign of a re-issued question text. A language is
    reported when answers are missing beyond a small tolerance or such columns exist. The result is
    for a warning in the log only.
    """
    if not isinstance(receipts, ReceiptIndex) or not receipts.found:
        return []
    counted = {}
    for answer in answers:
        if answer.get('receipt_id'):
            counted[answer['receipt_id']] = answer
    problems = []
    for lang, config in NPS_SURVEYS.items():
        surveys = receipts.surveys[lang]
        answered = [rid for rid, receipt in surveys.items() if receipt['answered']]
        missing = [rid for rid in answered if rid not in counted]
        suspicious = {}
        for row in data:
            if (row.get('receipt_id') or '').strip() not in surveys:
                continue
            if (row.get('receipt_id') or '').strip() in counted:
                continue   # the row has a counted answer: nothing lost on it
            for column, value in row.items():
                if column is None or column in SERVICE_COLUMNS or is_question_column(column):
                    continue
                if looks_like_score(value):
                    suspicious[column] = suspicious.get(column, 0) + 1
        tolerance = max(2, len(answered) // 200)
        if len(missing) > tolerance or suspicious:
            problems.append({
                'language': lang,
                'country': config['country_code'],
                'survey_receipts_answered': len(answered),
                'answers_counted': len(answered) - len(missing),
                'answers_missing': len(missing),
                'suspicious_columns': suspicious,
            })
    return problems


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
    """Rows for the review sheet: replies that carry a text.

    An answer without a text (a bare NPS score) does not go to the sheet; it counts in BigQuery only.
    """
    reviews = []
    for result in results:
        date_obj = result.get('date')
        if date_obj is None or not str(result.get('review') or '').strip():
            continue
        score = result.get('score')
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

    def get_conversation(self, conversation_id):
        """One conversation of the workspace (``GET /conversations/{id}``); None when it no longer exists."""
        response = self._make_request_with_retry('GET', f"{self.base_url}/conversations/{conversation_id}",
                                                 headers=self.headers)
        if response.status_code == 200:
            return response.json()
        if response.status_code == 404:
            logging.warning(f"Conversation {conversation_id} is not available (HTTP 404)")
            return None
        raise IntercomExportError(f"Cannot read conversation {conversation_id}: "
                                  f"HTTP {response.status_code} {response.text[:300]}")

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
                rows, receipts = self.download_export_results(download_url)
                logging.info(f"Loaded {len(rows)} rows with NPS question columns, {len(receipts.oneoff)} "
                             f"receipts of the one-off surveys, {sum(len(x) for x in receipts.surveys.values())} "
                             f"NPS survey receipts, {len(receipts.branches)} branch receipts")
                return rows, receipts

            if state == 'no_data':
                logging.warning(f"Export job {job_id}: no data for {window_start} .. {window_end}")
                return [], ReceiptIndex()

            if state in ('failed', 'canceled'):
                raise IntercomExportError(f"Export job {job_id} {state}: {status_info.get('message', 'unspecified')}")

            time.sleep(EXPORT_POLL_SECONDS)

        raise IntercomExportError(
            f"Export job {job_id} did not complete within {EXPORT_POLL_ATTEMPTS * EXPORT_POLL_SECONDS} seconds"
        )

    def get_nps_data(self, start_date, end_date):
        """Rows of the Intercom content data export for the half-open range [start_date, end_date) and
        the receipt index of the export: ``(rows, receipts)``.

        One export job covers at most 90 days, so a longer range is fetched window by window — one
        job at a time — and the parts are merged.
        """
        rows, receipts = [], ReceiptIndex()
        windows = split_into_windows(start_date, end_date)
        for number, (window_start, window_end) in enumerate(windows, 1):
            logging.info(f"Export window {number}/{len(windows)}: {window_start} .. {window_end}")
            part_rows, part_receipts = self.export_window(window_start, window_end)
            rows.extend(part_rows)
            receipts.merge(part_receipts)
        return rows, receipts


class FetchIntercomData(beam.DoFn):
    """DoFn that fetches the Intercom export and emits the survey answers grouped by country.

    Main output: ``{'region': country, 'results': answers}`` — only rows with an NPS score
    (survey_answers); rows of the other export files are dropped when the archive is read. Tagged
    output ``reviews``: the free-form answers (follow-up chats and the texts of the one-off surveys)
    when ``fetch_chat_reviews`` is on.
    """

    def __init__(self, api_key, start_date, end_date, fetch_chat_reviews=True):
        self.api_key = api_key
        self.start_date = start_date
        self.end_date = end_date
        self.fetch_chat_reviews = fetch_chat_reviews

    def process(self, _):
        intercom_service = IntercomService(self.api_key)
        data, receipts = intercom_service.get_nps_data(self.start_date, self.end_date)

        if not data:
            logging.warning("The Intercom export has no rows with NPS question columns")
            return

        logging.info(f"Loaded {len(data)} rows with NPS question columns, {len(receipts.oneoff)} "
                     f"receipts of the one-off surveys, {len(receipts.branches)} branch receipts")

        answers = survey_answers(data, receipts)
        for problem in unnoticed_answers(data, answers, receipts):
            logging.warning(
                "NPS answers may be lost for %s (%s): survey receipts with an answer event %d, answers "
                "counted %d, missing %d; columns with an NPS-like value outside the configured questions: %s",
                problem['language'], problem['country'], problem['survey_receipts_answered'],
                problem['answers_counted'], problem['answers_missing'], problem['suspicious_columns']
            )

        if self.fetch_chat_reviews:
            for review in collect_reviews(intercom_service, data, receipts, answers):
                yield beam.pvalue.TaggedOutput('reviews', review)

        for country_code, results in group_by_country(answers).items():
            yield {
                'region': country_code,
                'results': results
            }


class CalculateNPS(beam.DoFn):
    """DoFn that calculates the NPS metric: one Beam Row per period and country.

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

        nps_results = [beam.Row(**row) for row in nps_rows(results, self.period_type, self.run_period, self.months)]
        logging.info(f"Calculated NPS for {len(nps_results)} periods in region {region}")

        for nps_result in nps_results:
            yield nps_result


def short_lived_sheets_token(credentials, lifetime_seconds=3600):
    """A spreadsheets-scoped access token for the service account of compute credentials.

    On a Dataflow VM the default token carries the scopes of the VM (cloud-platform and a few more) and
    the Sheets API rejects it with ACCESS_TOKEN_SCOPE_INSUFFICIENT; asking for another scope changes
    nothing, the metadata server returns the scopes of the VM. The IAM Credentials API mints a token
    for the same service account with the scopes it is asked for; the worker needs
    ``iam.serviceAccounts.getAccessToken`` on its own account (``roles/iam.serviceAccountTokenCreator``).
    """
    credentials.refresh(AuthRequest())
    email = getattr(credentials, 'service_account_email', None)
    if not email:
        raise RuntimeError('the default credentials carry no service account e-mail')
    response = requests.post(
        f"{IAM_CREDENTIALS_API}/projects/-/serviceAccounts/{email}:generateAccessToken",
        headers={'Authorization': f"Bearer {credentials.token}", 'Content-Type': 'application/json'},
        json={'scope': SHEETS_SCOPES, 'lifetime': f'{int(lifetime_seconds)}s'},
        timeout=120,
    )
    if response.status_code != 200:
        raise RuntimeError(f"IAM Credentials API generateAccessToken -> HTTP {response.status_code}: "
                           f"{response.text[:300]}")
    logging.info(f"Sheets access token for {email} minted through the IAM Credentials API")
    return google.oauth2.credentials.Credentials(token=response.json()['accessToken'])


def sheets_credentials(credentials_path=None):
    """Credentials for the Google Sheets API.

    A service-account key file (``--credentials_path``) is used when given. Otherwise the default
    credentials of the worker: on a Dataflow VM they belong to the worker service account but carry
    the scopes of the VM, which the Sheets API does not accept — then a short-lived token of the same
    service account with the Sheets scope is minted through the IAM Credentials API (no key needed).
    """
    if credentials_path:
        logging.info(f"Using service-account credentials from file: {credentials_path}")
        return service_account.Credentials.from_service_account_file(credentials_path, scopes=SHEETS_SCOPES)
    credentials, _ = google.auth.default()
    if isinstance(credentials, service_account.Credentials):
        return credentials.with_scopes(SHEETS_SCOPES)
    if isinstance(credentials, compute_engine.Credentials):
        return short_lived_sheets_token(credentials)
    credentials, _ = google.auth.default(scopes=SHEETS_SCOPES)   # a local run: the scope is asked directly
    return credentials


def write_to_sheets(reviews, spreadsheet_id, credentials_path=None):
    """Appends the reviews to the 'NPS Reviews' sheet, in the layout the sheet already has.

    Every error raises: a silent sheet write had been failing for a year and a half while the job
    stayed green.
    """
    if not reviews:
        logging.warning("Empty reviews list – nothing to write to Google Sheets")
        return None

    logging.info(f"Starting to write {len(reviews)} reviews to Google Sheets (ID: {spreadsheet_id})")

    credentials = sheets_credentials(credentials_path)
    service = build('sheets', 'v4', credentials=credentials, cache_discovery=False)

    sheet_metadata = service.spreadsheets().get(spreadsheetId=spreadsheet_id).execute()
    sheets = sheet_metadata.get('sheets', [])

    # Create the review sheet with the header when it does not exist
    if not any(sheet['properties']['title'] == REVIEW_SHEET for sheet in sheets):
        logging.info(f"'{REVIEW_SHEET}' sheet not found, creating a new one")
        add_sheet = {'addSheet': {'properties': {'title': REVIEW_SHEET,
                                                  'gridProperties': {'rowCount': 2000, 'columnCount': len(REVIEW_SHEET_COLUMNS)}}}}
        service.spreadsheets().batchUpdate(spreadsheetId=spreadsheet_id, body={'requests': [add_sheet]}).execute()
        service.spreadsheets().values().update(
            spreadsheetId=spreadsheet_id, range=f"{REVIEW_SHEET}!A1", valueInputOption='RAW',
            body={'values': [REVIEW_SHEET_COLUMNS]}).execute()
    else:
        header = service.spreadsheets().values().get(spreadsheetId=spreadsheet_id,
                                                     range=f"{REVIEW_SHEET}!A1:{chr(64 + len(REVIEW_SHEET_COLUMNS))}1").execute()
        if (header.get('values') or [[]])[0][:len(REVIEW_SHEET_COLUMNS)] != REVIEW_SHEET_COLUMNS:
            logging.warning(f"'{REVIEW_SHEET}' header {header.get('values')} differs from {REVIEW_SHEET_COLUMNS}: "
                            "the rows are still written in the code layout")

    # The first free row: one row per value of column A (header included)
    values = service.spreadsheets().values().get(spreadsheetId=spreadsheet_id, range=f"{REVIEW_SHEET}!A:A").execute().get('values', [])
    next_row = len(values) + 1
    logging.info(f"Detected {next_row - 1} existing rows, starting to write from row {next_row}")

    rows = []
    for review in reviews:
        review_dict = review._asdict() if hasattr(review, '_asdict') else review
        rows.append([str(review_dict.get('user_uuid', '')), str(review_dict.get('country', '')),
                     str(review_dict.get('date', '')), str(review_dict.get('quarter', '')),
                     str(review_dict.get('score', 0)), str(review_dict.get('review', ''))])

    results = []
    for i in range(0, len(rows), BATCH_SIZE):
        current_row = next_row + i
        result = service.spreadsheets().values().update(
            spreadsheetId=spreadsheet_id, range=f"{REVIEW_SHEET}!A{current_row}", valueInputOption='RAW',
            body={'values': rows[i:i + BATCH_SIZE]}).execute()
        results.append(result)
        logging.info(f"Wrote {result.get('updatedRows', 0)} rows starting from row {current_row}")

    total_written = sum(result.get('updatedRows', 0) for result in results)
    logging.info(f"Total of {total_written} reviews written to Google Sheets out of {len(rows)} passed")
    return results


class WriteReviewsToSheets(beam.DoFn):
    """DoFn that writes the reviews into the review sheet.

    An error fails the pipeline: the sheet is configured on purpose, and a write that fails silently
    would go unnoticed for months (it did).
    """

    def __init__(self, spreadsheet_id, credentials_path=None):
        self.spreadsheet_id = spreadsheet_id
        self.credentials_path = credentials_path

    def process(self, _, reviews_as_list):
        """``reviews_as_list`` is the list of the collected review records; only those with a text go to the sheet."""
        reviews = format_reviews(reviews_as_list or [])
        if not reviews:
            logging.warning("No review with a text – nothing to write")
            return

        logging.info(f"{len(reviews)} reviews were passed to the Google Sheets write function")
        results = write_to_sheets(reviews, self.spreadsheet_id, credentials_path=self.credentials_path)
        if not results:
            logging.warning("Write to Google Sheets skipped, empty result")
            yield {'status': 'no_data', 'written_reviews': 0}
            return
        total_written = sum(result.get('updatedRows', 0) for result in results)
        logging.info(f"Total of {total_written} reviews written to Google Sheets out of {len(reviews)} passed")
        yield {'status': 'success', 'written_reviews': total_written}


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


def shift_month(month, offset):
    """'YYYY-MM' moved by ``offset`` months (negative = back)."""
    year, number = (int(x) for x in month.split('-'))
    index = year * 12 + number - 1 + offset
    return f"{index // 12:04d}-{index % 12 + 1:02d}"


def restate_period(period_offset, restate_months, today=None):
    """Months and export range of a regular monthly job with restatement: (start_date, end_date, months).

    The job reports the regular month and the ``restate_months`` months before it, so late answers
    (given after the end of the month of their survey) get into the table with the next runs. The
    export runs from the first day of the earliest of these months to today (UTC).
    """
    if restate_months < 1:
        raise ValueError("restate_months must be at least 1")
    today = today or date.today()
    first_of_month = today.replace(day=1)
    for _ in range(period_offset):
        first_of_month = (first_of_month - timedelta(days=1)).replace(day=1)
    last = first_of_month.strftime('%Y-%m')
    months = [shift_month(last, -offset) for offset in range(restate_months, -1, -1)]
    return months[0] + '-01', today.isoformat(), months


def bq_table_ref(table):
    """project:dataset.table of a pipeline parameter as a BigQuery SQL reference."""
    project, rest = table.split(':', 1)
    return '`' + '.'.join([project] + rest.split('.', 1)) + '`'


def replace_months_script(table, months, rows):
    """One transaction: delete the rows of ``months`` in the table, insert the given rows.

    ``rows`` are NPS rows (month, country, total, promoters, neutral, detractors). The values are
    validated and go into the statement as literals: a few rows, no parameters needed.
    """
    if not months or not all(re.fullmatch(r'\d{4}-\d{2}', month) for month in months):
        raise ValueError(f"months must be YYYY-MM strings, got {months}")
    values = []
    for row in rows:
        if not re.fullmatch(r'\d{4}-\d{2}', str(row['month'])) or row['month'] not in months:
            raise ValueError(f"row month {row['month']!r} is outside {months}")
        if not re.fullmatch(r'[A-Z]{2}', str(row['country'])):
            raise ValueError(f"country must be two capital letters, got {row['country']!r}")
        numbers = [int(row[name]) for name in ('total', 'promoters', 'neutral', 'detractors')]
        values.append(f"('{row['month']}', '{row['country']}', {', '.join(str(n) for n in numbers)})")
    reference = bq_table_ref(table)
    month_list = ', '.join(f"'{month}'" for month in months)
    columns = 'month, country, total, promoters, neutral, detractors'
    return (
        "BEGIN TRANSACTION;\n"
        f"DELETE FROM {reference} WHERE month IN ({month_list});\n"
        + (f"INSERT INTO {reference} ({columns}) VALUES\n" + ",\n".join(values) + ";\n" if values else "")
        + "COMMIT;"
    )


def create_nps_table_script(table):
    """CREATE TABLE IF NOT EXISTS for the NPS table with the pipeline schema."""
    types = {'STRING': 'STRING', 'INTEGER': 'INT64'}
    columns = ', '.join(f"{field['name']} {types[field['type']]}" for field in NPS_SCHEMA['fields'])
    return f"CREATE TABLE IF NOT EXISTS {bq_table_ref(table)} ({columns})"


def run_script(client, sql):
    """Run a BigQuery script to the end; an error fails the pipeline."""
    job = client.query(sql)
    job.result()
    return job


class ReplaceMonths(beam.DoFn):
    """DoFn that rewrites the rows of the given months in the target table in one transaction.

    Receives the list of NPS rows of the run. The months are deleted and the rows inserted inside a
    single transaction, so a rerun never leaves duplicates and a failure leaves the table as it was.
    """

    def __init__(self, target_table, months, client_factory=None):
        self.target_table = target_table
        self.months = list(months)
        self.client_factory = client_factory

    def client(self):
        if self.client_factory:
            return self.client_factory()
        from google.cloud import bigquery  # imported here: the tests run without the library
        return bigquery.Client()

    def process(self, rows):
        rows = rows or []
        client = self.client()
        run_script(client, create_nps_table_script(self.target_table))
        run_script(client, replace_months_script(self.target_table, self.months, rows))
        by_month = {}
        for row in rows:
            by_month[row['month']] = by_month.get(row['month'], 0) + 1
        logging.info(f"Replaced months {self.months} in {self.target_table}: {len(rows)} rows written, "
                     f"per month {by_month}")
        yield {'months': self.months, 'rows_written': len(rows)}


def html_to_text(markup):
    """Text of an Intercom message body: block tags become line breaks, entities are unescaped."""
    text = re.sub(r'<br\s*/?>', '\n', markup or '', flags=re.IGNORECASE)
    text = re.sub(r'</(p|div|li)>', '\n', text, flags=re.IGNORECASE)
    text = re.sub('<[^<]+?>', '', text)
    text = html.unescape(text)
    text = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]', '', text)
    return text.strip()


def utc_datetime(epoch_seconds):
    """Naive UTC datetime of a Unix time; None for a missing or unparsable value."""
    try:
        return datetime.fromtimestamp(int(epoch_seconds), tz=timezone.utc).replace(tzinfo=None)
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def conversation_replies(conversation):
    """What the contact wrote in a conversation: (datetime, author, text) per comment authored by the user."""
    replies = []
    source = conversation.get('source') or {}
    author = source.get('author') or {}
    text = html_to_text(source.get('body'))
    if author.get('type') == 'user' and text:
        replies.append((utc_datetime(conversation.get('created_at')), author, text))
    parts = (conversation.get('conversation_parts') or {}).get('conversation_parts') or []
    for part in parts:
        if part.get('part_type') != 'comment':
            continue
        author = part.get('author') or {}
        text = html_to_text(part.get('body'))
        if author.get('type') == 'user' and text:
            replies.append((utc_datetime(part.get('created_at')), author, text))
    return replies


def starter_branch(conversation):
    """(language, kind) read from the first message of the conversation, or (None, None)."""
    text = html_to_text((conversation.get('source') or {}).get('body'))
    for language, patterns in NPS_CHAT_PATTERNS.items():
        for kind, pattern in patterns.items():
            if re.search(pattern, text, re.IGNORECASE):
                return language, kind
    return None, None


class SurveyLookup:
    """The NPS survey receipts of an export indexed by (language, user), sorted by the time the survey was sent."""

    def __init__(self, receipts):
        self.by_user = {}
        for language, surveys in receipts.surveys.items():
            for receipt in surveys.values():
                sent = parse_datetime(receipt['received_at'])
                if sent is not None and receipt['user_id']:
                    self.by_user.setdefault((language, receipt['user_id']), []).append((sent, receipt))
        for entries in self.by_user.values():
            entries.sort(key=lambda entry: entry[0])

    def latest_before(self, language, user_id, moment):
        """The latest survey of the user sent not later than ``moment``: in the language of the chat first,
        without such a survey in any language."""
        languages = ([language] if language else []) + [lang for lang in NPS_SURVEYS if lang != language]
        for lang in languages:
            found = None
            for sent, receipt in self.by_user.get((lang, user_id), ()):
                if sent > moment:
                    break
                found = receipt
            if found:
                return found
        return None


def survey_lookup(receipts):
    """The SurveyLookup of a ReceiptIndex (built once and kept on the index)."""
    lookup = getattr(receipts, '_survey_lookup', None)
    if lookup is None:
        lookup = receipts._survey_lookup = SurveyLookup(receipts)
    return lookup


def latest_survey_before(receipts, language, user_id, moment):
    """The latest NPS survey receipt of the user sent not later than ``moment`` (a datetime)."""
    return SurveyLookup(receipts).latest_before(language, user_id, moment)


def review_records(conversation, branch, receipts, scores):
    """Review records of the follow-up chat: one per comment written by the contact.

    The score and the time of the survey are taken from the latest survey of the same user sent
    before the reply — the branch follows the user's first-ever rating, not necessarily this
    survey's answer, so the score is that survey's own one and may be missing (None).
    """
    starter_language, kind = starter_branch(conversation)
    language = next((lang for lang in NPS_SURVEYS if lang == starter_language), None) or branch['language']
    kind = kind or branch['kind']
    user_id = branch['user_id'] or next((author.get('id') for _, author, _ in conversation_replies(conversation) if author.get('id')), None)
    records = []
    for answered_at, author, text in conversation_replies(conversation):
        survey = survey_lookup(receipts).latest_before(language, user_id, answered_at) if answered_at else None
        records.append({
            'conversation_id': str(conversation.get('id') or branch['conversation_id']),
            'receipt_id': branch['receipt_id'],
            'user_uuid': str(author.get('id') or user_id or ''),
            'user_external_id': (survey or branch).get('user_external_id') or None,
            'user_name': str(author.get('name') or (survey or branch).get('name') or ''),
            'user_email': str(author.get('email') or (survey or branch).get('email') or ''),
            'country': NPS_SURVEYS[language]['country_code'],
            'survey_received_at': parse_datetime(survey['received_at']) if survey else None,
            'date': answered_at,
            'score': scores.get(survey['receipt_id']) if survey else None,
            'category': kind,
            'review': text,
            'source': 'survey_chat',
        })
    return records


def survey_text_answers(data, receipts=None):
    """Free-text answers written into the one-off NPS surveys themselves (they had a text question).

    One record per survey receipt with a non-empty text; needs the receipt file to name the survey.
    """
    records, seen = [], set()
    if not isinstance(receipts, ReceiptIndex) or not receipts.found:
        return records
    for lang, config in NPS_SURVEYS.items():
        question = config.get('oneoff_text_question')
        if not question or not data:
            continue
        columns = nps_question_columns(data[0], question)
        for row in data:
            receipt_id = (row.get('receipt_id') or '').strip()
            text = next((html_to_text(str(row[c])) for c in columns if row.get(c) and str(row[c]).strip()), '')
            if not text or not receipt_id or receipt_id in seen or receipt_id not in receipts.surveys[lang]:
                continue
            received_at = parse_datetime(row.get('received_at'))
            if received_at is None:
                continue
            seen.add(receipt_id)
            records.append({
                'conversation_id': None,
                'receipt_id': receipt_id,
                'user_uuid': str(row.get('user_id') or ''),
                'user_external_id': (row.get('user_external_id') or None),
                'user_name': str(row.get('name') or ''),
                'user_email': str(row.get('email') or ''),
                'country': config['country_code'],
                'survey_received_at': received_at,
                'date': parse_datetime(row.get('completed_at')) or received_at,
                'score': extract_score(row, config['oneoff_question']),
                'category': None,
                'review': text,
                'source': 'survey_text',
            })
    return records


def collect_reviews(service, data, receipts, answers, pause=0.3):
    """All free-form answers of an export: chats of the follow-up branches and texts of the one-off surveys.

    Every branch receipt the contact replied to has a conversation id; each of these conversations is
    read once (``pause`` seconds between requests; a rate limit stops the pipeline).
    """
    scores = {answer['receipt_id']: answer['score'] for answer in answers if answer.get('receipt_id')}
    branches = {}
    for branch in receipts.branches:
        # a reply is known from the receipt row (reply in the window of the send) or from a reply event
        # in any window of the export
        if branch['conversation_id'] and (branch['replied'] or branch['receipt_id'] in receipts.reply_events):
            branches.setdefault(branch['conversation_id'], branch)
    records = []
    for conversation_id, branch in branches.items():
        conversation = service.get_conversation(conversation_id)
        if pause:
            time.sleep(pause)
        if conversation:
            records.extend(review_records(conversation, branch, receipts, scores))
    logging.info(f"Follow-up chats: {len(branches)} conversations with a reply, {len(records)} texts")
    records.extend(survey_text_answers(data, receipts))
    return records


REVIEW_SCHEMA = {
    'fields': [
        {'name': 'conversation_id', 'type': 'STRING'},
        {'name': 'receipt_id', 'type': 'STRING'},
        {'name': 'user_uuid', 'type': 'STRING'},
        {'name': 'user_external_id', 'type': 'STRING'},
        {'name': 'user_name', 'type': 'STRING'},
        {'name': 'user_email', 'type': 'STRING'},
        {'name': 'country', 'type': 'STRING'},
        {'name': 'survey_received_at', 'type': 'TIMESTAMP'},
        {'name': 'answered_at', 'type': 'TIMESTAMP'},
        {'name': 'score', 'type': 'INTEGER'},
        {'name': 'followup_kind', 'type': 'STRING'},
        {'name': 'review', 'type': 'STRING'},
        {'name': 'source', 'type': 'STRING'},
    ]
}

SQL_TYPES = {'STRING': 'STRING', 'TIMESTAMP': 'TIMESTAMP', 'INTEGER': 'INT64'}


def review_values(record):
    """Values of a review record in the order of REVIEW_SCHEMA."""
    return [record.get('conversation_id'), record.get('receipt_id'), record.get('user_uuid'),
            record.get('user_external_id'), record.get('user_name'), record.get('user_email'), record.get('country'),
            record.get('survey_received_at'), record.get('date'), record.get('score'), record.get('category'),
            record.get('review'), record.get('source')]


def sql_text(text):
    """A string as the inside of a BigQuery single-quoted literal.

    GoogleSQL escapes with a backslash: a quote is ``\'`` (two quotes would concatenate two literals)
    and a line break has to be ``\n`` / ``\r`` — a raw one closes the literal.
    """
    escapes = {'\\': '\\\\', "'": "\\'", '\n': '\\n', '\r': '\\r'}
    return ''.join(escapes.get(char) or (f'\\u{ord(char):04x}' if ord(char) < 0x20 else char) for char in text)


def sql_literal(value):
    """BigQuery SQL literal of None, an int, a UTC datetime or a string."""
    if value is None:
        return 'NULL'
    if isinstance(value, bool):
        return 'TRUE' if value else 'FALSE'
    if isinstance(value, int):
        return str(value)
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        fraction = f".{value.microsecond:06d}" if value.microsecond else ''
        return f"TIMESTAMP '{value.strftime('%Y-%m-%d %H:%M:%S')}{fraction}'"
    if isinstance(value, str):
        return "'" + sql_text(value) + "'"
    raise ValueError(f"unsupported literal {value!r}")


def in_review_sheet(review, sheet_month=None):
    """True for a review with a text that goes to the review sheet.

    Without ``sheet_month`` every review goes (the run covers one month). With restatement the run
    covers several months and would append every text again on each of them; then only the reviews
    of the latest reported month go, so each text reaches the sheet once.
    """
    if not str(review.get('review') or '').strip():
        return False
    if sheet_month and (review.get('date') is None or review['date'].strftime('%Y-%m') != sheet_month):
        return False
    return True


def create_reviews_table_script(table):
    """CREATE TABLE IF NOT EXISTS for the reviews table with the pipeline schema."""
    columns = ', '.join(f"{field['name']} {SQL_TYPES[field['type']]}" for field in REVIEW_SCHEMA['fields'])
    return f"CREATE TABLE IF NOT EXISTS {bq_table_ref(table)} ({columns})"


def replace_reviews_script(table, records):
    """One transaction: delete the reviews of the collected receipts, insert the collected ones.

    A rerun of the same period replaces its rows instead of duplicating them; receipts outside the
    run are not touched.
    """
    names = [field['name'] for field in REVIEW_SCHEMA['fields']]
    receipts = sorted({str(record['receipt_id']) for record in records})
    if not receipts or not all(re.fullmatch(r'\d+', receipt) for receipt in receipts):
        raise ValueError("every review needs a numeric receipt_id")
    values = []
    for record in records:
        values.append('(' + ', '.join(sql_literal(value) for value in review_values(record)) + ')')
    reference = bq_table_ref(table)
    return (
        "BEGIN TRANSACTION;\n"
        + f"DELETE FROM {reference} WHERE receipt_id IN ({', '.join(sql_literal(r) for r in receipts)});\n"
        + f"INSERT INTO {reference} ({', '.join(names)}) VALUES\n" + ',\n'.join(values) + ";\n"
        + "COMMIT;"
    )


class ReplaceReviews(beam.DoFn):
    """DoFn that writes the collected reviews into the reviews table in one transaction.

    Receives the list of review records of the run; the rows of the same receipts are replaced.
    """

    def __init__(self, target_table, client_factory=None):
        self.target_table = target_table
        self.client_factory = client_factory

    def client(self):
        if self.client_factory:
            return self.client_factory()
        from google.cloud import bigquery  # imported here: the tests run without the library
        return bigquery.Client()

    def process(self, records):
        records = [record for record in (records or []) if str(record.get('review') or '').strip()]
        if not records:
            yield {'rows_written': 0}
            return
        client = self.client()
        run_script(client, create_reviews_table_script(self.target_table))
        run_script(client, replace_reviews_script(self.target_table, records))
        by_source = {}
        for record in records:
            by_source[record['source']] = by_source.get(record['source'], 0) + 1
        logging.info(f"Wrote {len(records)} reviews into {self.target_table}: {by_source}")
        yield {'rows_written': len(records), 'by_source': by_source}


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
                        help="Read the NPS follow-up chats (one request per replied branch message) and the texts "
                             "written into the one-off surveys; the texts go to the review sheet and to "
                             "--reviews_table. 'false' = surveys only (rehearsals, backfills)")

    parser.add_argument('--reviews_table', default='',
                        help='BigQuery table for the free-form answers (project:dataset.table); '
                             'empty = they are not written to BigQuery')

    parser.add_argument('--credentials_path', help='Path to service account credentials file for Google Sheets')

    parser.add_argument('--debug', type=str, default='false', choices=['true', 'false'],
                        help='Enable debug mode (aggregate every period of the export, no period filter)')

    parser.add_argument('--restate_months', type=int, default=0,
                        help='Regular monthly job only: also recompute this many months before the reported one '
                             'and rewrite all of them in the target table in one transaction (0 = off: append the '
                             'reported month only). Late answers given after the end of their month get in with '
                             'the following runs.')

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
    restate_months = known_args.restate_months
    if restate_months and (date_range or debug_mode or known_args.period_type != 'monthly'):
        parser.error('--restate_months applies to the regular monthly job: no date range, no debug mode')

    if date_range:
        start_date, end_date = known_args.start_date, known_args.end_date
        for value in (start_date, end_date):
            try:
                datetime.strptime(value, "%Y-%m-%d")
            except ValueError:
                parser.error(f'Dates must be in YYYY-MM-DD format, got {value!r}')
    elif restate_months:
        start_date, end_date, months = restate_period(known_args.period_offset, restate_months)
    else:
        start_date, end_date = calculate_period_dates(
            known_args.period_type,
            known_args.period_offset
        )

    if restate_months:
        run_period = None
    else:
        run_period, months = period_selection(
            start_date, end_date, date_range, debug_mode, known_args.period_type
        )

    logging.info(
        f"Starting NPS pipeline: {'date range' if date_range else known_args.period_type + ' job'} "
        f"{start_date}..{end_date}, period {run_period or ('months ' + ', '.join(months) if months else 'debug mode')}"
        + (f", restating {restate_months} previous months" if restate_months else "")
    )

    with beam.Pipeline(options=pipeline_options) as p:
        # Create a dummy input element to kick off the pipeline
        dummy_input = p | "Create Dummy Input" >> beam.Create([None])

        # Fetch the Intercom export: survey answers (main output) and free-form answers (tag "reviews")
        fetched = dummy_input | "Fetch Survey Data" >> beam.ParDo(
            FetchIntercomData(
                known_args.api_key,
                start_date,
                end_date,
                fetch_chat_reviews
            )
        ).with_outputs('reviews', main='answers')
        intercom_data, reviews = fetched['answers'], fetched['reviews']

        if not fetch_chat_reviews:
            logging.info("Follow-up chats are not read (fetch_chat_reviews=false)")

        # Calculate NPS from the survey answers
        nps_for_bq = intercom_data | "Calculate NPS" >> beam.ParDo(
            CalculateNPS(
                period_type=known_args.period_type,
                run_period=run_period,
                months=months
            )
        ) | "Format NPS for BigQuery" >> beam.Map(lambda row: row._asdict())

        if restate_months:
            # Restatement: all reported months are rewritten in one transaction (no duplicates on a rerun)
            nps_rows = nps_for_bq | "Collect NPS rows" >> beam.combiners.ToList()
            replace_result = nps_rows | "Reshuffle NPS rows" >> beam.Reshuffle() | "Replace months in BigQuery" >> beam.ParDo(
                ReplaceMonths(known_args.target_table, months)
            )
            replace_result | "Log replace result" >> beam.Map(
                lambda result: logging.info(f"BigQuery replace result: {result}")
            )
        else:
            # Write NPS data to BigQuery
            nps_for_bq | "Write NPS to BigQuery" >> WriteToBigQuery(
                known_args.target_table,
                schema=NPS_SCHEMA,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
            )

        # The sheet is written after the reviews table (when it is written at all): the primary outputs
        # first, the secondary sink last, so a failing sheet write does not cut them off
        after_reviews = dummy_input
        if known_args.reviews_table:
            # Free-form answers → reviews table; the rows of the same receipts are replaced in one transaction
            review_records = reviews | "Collect review records" >> beam.combiners.ToList()
            reviews_result = review_records | "Reshuffle review records" >> beam.Reshuffle() | "Replace reviews in BigQuery" >> beam.ParDo(
                ReplaceReviews(known_args.reviews_table)
            )
            after_reviews = reviews_result | "Log reviews result" >> beam.Map(
                lambda result: logging.info(f"Reviews table result: {result}")
            )

        if not known_args.spreadsheet_id:
            logging.info("Google Sheets write is off (spreadsheet_id is empty)")
            return

        # Reviews with a text → Google Sheets; under restatement only those of the latest reported month
        sheet_month = months[-1] if (restate_months and months) else None
        if sheet_month:
            logging.info(f"Reviews of {sheet_month} go to the review sheet (the run reports {months})")
        reviews_for_sheets = reviews | "Reviews of the reported month" >> beam.Filter(
            lambda review: in_review_sheet(review, sheet_month)
        )
        reviews_as_list = reviews_for_sheets | "Collect Reviews" >> beam.combiners.ToList()

        sheets_result = after_reviews | "Write Reviews to Sheets" >> beam.ParDo(
            WriteReviewsToSheets(
                known_args.spreadsheet_id,
                known_args.credentials_path
            ),
            reviews_as_list=beam.pvalue.AsSingleton(reviews_as_list, default_value=[])
        )

        # Log the outcome
        sheets_result | "Log Sheets Result" >> beam.Map(
            lambda result: logging.info(f"Sheets write result: {result}")
        )


if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()
