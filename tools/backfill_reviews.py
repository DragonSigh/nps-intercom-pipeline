#!/usr/bin/env python3
"""Backfill of the free-form answers from Intercom exports on disk — the same functions as the pipeline.

    python tools/backfill_reviews.py --export /path/to/export_root [--export ...] \\
        --env-file /path/to/.env --cache /path/to/cache_dir --out /path/to/reviews.ndjson \\
        [--table healbe-1071:staging.nps_reviews_backfill] [--pause 0.3] [--no-fetch] [--account A]

What it does:

1. reads every export folder (``<export>/csv/``) exactly as the pipeline does: answer rows and the receipt index;
2. collects the texts written into the one-off NPS surveys (they are in the export itself);
3. reads the conversation of every follow-up branch receipt the contact replied to (one GET per conversation,
   ``pause`` seconds between requests; a rate limit 429/420 or any other error stops the run). Conversations are
   cached as JSON lines, so a stopped run continues where it left out;
4. writes all records as newline-delimited JSON with the columns of the reviews table and prints the statistics;
5. with --table loads them into BigQuery (WRITE_TRUNCATE) with the schema of the pipeline.

The Intercom key is read from --env-file into memory only. The output and the cache hold personal data
(names, e-mails, texts): keep them outside any repository.
"""
from __future__ import annotations

import argparse
import collections
import glob
import json
import logging
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

try:
    import googleapiclient.discovery  # noqa: F401
except ModuleNotFoundError:  # the backfill never touches Google Sheets; a local interpreter may lack the client
    import types
    stubs = {name: types.ModuleType(name) for name in ("googleapiclient", "googleapiclient.discovery")}
    stubs["googleapiclient.discovery"].build = lambda *args, **kwargs: None
    sys.modules.update(stubs)

import nps_intercom  # noqa: E402
from nps_intercom import (  # noqa: E402
    REVIEW_SCHEMA, ReceiptIndex, collect_reviews, receipt_index_from_csv, rows_from_csv, survey_answers,
)

logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
COLUMNS = [field['name'] for field in REVIEW_SCHEMA['fields']]


def read_exports(roots):
    rows, receipts = [], ReceiptIndex()
    for root in roots:
        files = sorted(glob.glob(str(Path(root) / "*.csv"))) or sorted(glob.glob(str(Path(root) / "*" / "csv" / "*.csv")))
        if not files:
            raise SystemExit(f"{root}: no CSV files and no <export>/csv/ folders")
        for name in files:
            raw = Path(name).read_bytes()
            rows.extend(rows_from_csv(raw))
            receipts.merge(receipt_index_from_csv(raw))
    return rows, receipts


def json_value(value):
    if isinstance(value, datetime):
        return value.strftime('%Y-%m-%d %H:%M:%S') + (f".{value.microsecond:06d}" if value.microsecond else '')
    return value


def table_row(record):
    return dict(zip(COLUMNS, (json_value(value) for value in nps_intercom.review_values(record))))


def replied_branch_conversations(receipts):
    """Branch conversations to read — the same choice as ``collect_reviews`` makes.

    A reply is known from the receipt row (the reply fell into the window of the send) or from a reply
    event in any export window. A branch with an event only would be missed by a ``first_reply``-only
    choice: the first backfill read 1 232 of 1 278 replied conversations for that reason.
    """
    conversations = {}
    for branch in receipts.branches:
        if branch['conversation_id'] and (branch['replied'] or branch['receipt_id'] in receipts.reply_events):
            conversations.setdefault(branch['conversation_id'], branch)
    return conversations


def ndjson_line(record):
    """One table row as a JSON line for the BigQuery load.

    The line keeps non-ASCII characters as they are (UTF-8). ``ensure_ascii=True`` would write an emoji
    outside the BMP as a ``\\ud83d\\udc4d`` pair of escapes, and the BigQuery load keeps neither half:
    each becomes U+FFFD, so the text loses the character (checked on a scratch table: the escaped pair
    loads as two U+FFFD, the UTF-8 character loads as itself). BigQuery expects JSON data to be UTF-8 encoded.
    U+2028 and U+2029 are valid inside a JSON string but read as line breaks by some readers, so they stay escaped.
    """
    line = json.dumps(table_row(record), ensure_ascii=False)
    return line.replace('\u2028', '\\u2028').replace('\u2029', '\\u2029')


class CachedService:
    """IntercomService that keeps every conversation read in a JSON-lines file and never asks twice."""

    def __init__(self, api_key, cache_file: Path, pause: float):
        self.service = nps_intercom.IntercomService(api_key)
        self.cache_file, self.pause, self.conversations = cache_file, pause, {}
        self.fetched = self.failed = 0
        if cache_file.exists():
            # split on "\n" only: a text may hold the line separators U+2028 / U+0085 that splitlines() would cut
            for line in cache_file.read_text(encoding="utf-8").split("\n"):
                if line.strip():
                    item = json.loads(line)
                    self.conversations[item["id"]] = item["conversation"]

    def get_conversation(self, conversation_id):
        if conversation_id in self.conversations:
            return self.conversations[conversation_id]
        if self.pause:
            time.sleep(self.pause)
        try:
            conversation = self.service.get_conversation(conversation_id)
        except Exception as error:  # a rate limit or any API error: stop here, the cache keeps what is done
            self.failed += 1
            raise SystemExit(f"stopped at conversation {conversation_id}: {error}")
        conversation = self._store(conversation_id, conversation)
        return conversation

    def _store(self, conversation_id, conversation):
        self.conversations[conversation_id] = conversation
        with open(self.cache_file, 'a', encoding="utf-8") as fh:
            fh.write(json.dumps({"id": conversation_id, "conversation": conversation}, ensure_ascii=True) + "\n")
        return conversation

    def prefetch(self, conversation_ids, workers):
        """Read the conversations that are not cached yet, ``workers`` requests at a time.

        A rate limit (429/420) or any other error stops the whole run; what is read stays in the cache.
        """
        todo = [cid for cid in conversation_ids if cid not in self.conversations]
        print(f"  {len(todo)} conversations to read, {workers} at a time", flush=True)
        if not todo:
            return
        from concurrent.futures import ThreadPoolExecutor, as_completed
        import threading
        lock = threading.Lock()

        def read(conversation_id):
            if self.pause:
                time.sleep(self.pause)
            return conversation_id, self.service.get_conversation(conversation_id)

        stopped = False
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(read, cid) for cid in todo]
            for future in as_completed(futures):
                try:
                    conversation_id, conversation = future.result()
                except Exception as error:
                    stopped = True
                    self.failed += 1
                    for other in futures:
                        other.cancel()
                    raise SystemExit(f"stopped: {error}")
                if stopped:
                    continue
                with lock:
                    self._store(conversation_id, conversation)
                    self.fetched += 1
                    if self.fetched % 100 == 0:
                        print(f"  {time.strftime('%H:%M:%S')} read {self.fetched} conversations", flush=True)
        print(f"  {time.strftime('%H:%M:%S')} read {self.fetched} conversations, done", flush=True)


def stats(records):
    def counter(function):
        return dict(sorted(collections.Counter(function(record) for record in records).items()))

    report = {
        'records': len(records),
        'conversations_with_text': len({r['conversation_id'] for r in records if r['conversation_id']}),
        'by_source': counter(lambda r: r['source']),
        'by_country': counter(lambda r: r['country']),
        'by_followup_kind': counter(lambda r: str(r['category'])),
        'by_month': counter(lambda r: r['date'].strftime('%Y-%m')),
        'with_score': sum(1 for r in records if r['score'] is not None),
        'without_matched_survey': sum(1 for r in records if r['survey_received_at'] is None),
    }
    report['first_month'] = min(report['by_month']) if report['by_month'] else None
    report['last_month'] = max(report['by_month']) if report['by_month'] else None
    return report


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--export', action='append', required=True, type=Path, help='export folder or folder of exports')
    parser.add_argument('--env-file', type=Path, help='file with INTERCOM_API_KEY (needed to read conversations)')
    parser.add_argument('--cache', type=Path, help='JSON-lines cache of the conversations')
    parser.add_argument('--out', required=True, type=Path, help='newline-delimited JSON with the table columns')
    parser.add_argument('--table', help='project:dataset.table to load the records into (WRITE_TRUNCATE)')
    parser.add_argument('--pause', type=float, default=0.3, help='pause before every conversation request, seconds')
    parser.add_argument('--workers', type=int, default=6, help='concurrent conversation requests')
    parser.add_argument('--no-fetch', action='store_true', help='use the cache only, no Intercom requests')
    parser.add_argument('--account', help='gcloud account for the BigQuery load (default: the active one)')
    args = parser.parse_args(argv)
    logging.disable(logging.WARNING)

    rows, receipts = read_exports(args.export)
    answers = survey_answers(rows, receipts)
    branches = replied_branch_conversations(receipts)
    print(f"exports: {len(rows)} answer rows, {len(receipts.branches)} branch receipts, {len(branches)} with a reply")

    api_key = ''
    if args.env_file:
        for line in args.env_file.read_text(encoding="utf-8").splitlines():
            if line.strip().startswith("INTERCOM_API_KEY="):
                api_key = line.split("=", 1)[1].strip().strip('"').strip("'")
        if not api_key:
            raise SystemExit(f"INTERCOM_API_KEY not found in {args.env_file}")
    cache_file = args.cache or (args.out.parent / 'conversations_cache.jsonl')
    args.out.parent.mkdir(parents=True, exist_ok=True)
    service = CachedService(api_key, cache_file, 0 if args.no_fetch else args.pause)
    missing = [cid for cid in branches if cid not in service.conversations]
    if missing and (args.no_fetch or not api_key):
        raise SystemExit(f"{len(missing)} conversations are not in the cache and fetching is off")
    if missing:
        service.prefetch(list(branches), args.workers)

    # the pipeline's own collection: chats of the replied branches, then the texts of the one-off surveys
    records = collect_reviews(service, rows, receipts, answers, pause=0)
    print(f"conversations read now: {service.fetched}, in cache: {len(service.conversations)}")
    report = stats(records)
    print("reviews:", json.dumps(report, ensure_ascii=False))

    with open(args.out, 'w', encoding="utf-8") as fh:
        for record in records:
            fh.write(ndjson_line(record) + "\n")
    print(f"written {len(records)} rows to {args.out}")

    if args.table:
        from bq_common import BigQuery
        bq = BigQuery(account=args.account)
        if bq.table_exists(args.table):
            raise SystemExit(f"{args.table} already exists — not overwriting; drop it first")
        job = bq.load_ndjson(args.table, args.out.read_bytes(), REVIEW_SCHEMA, job_id=f"nps_reviews_backfill_{int(time.time())}")
        output = job.get('statistics', {}).get('load', {})
        print(f"loaded into {args.table}: job {job['jobReference']['jobId']}, output rows {output.get('outputRows')}")
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
