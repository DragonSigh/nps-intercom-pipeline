#!/usr/bin/env python3
"""Copy a BigQuery table to a backup table and save a CSV snapshot; print the control numbers.

    HTTPS_PROXY=http://127.0.0.1:1082 python tools/bq_backup_table.py \
        --source healbe-1071:backend.nps_metrics \
        --copy-to healbe-1071:staging.nps_metrics_backup_20261211 \
        --csv /path/to/nps_metrics_snapshot_20261211.csv

The copy is a BigQuery copy job with WRITE_EMPTY: an existing destination is never overwritten.
The control numbers (rows, distinct keys, key range, sums of the numeric columns, sha256 of the sorted
rows) are printed for the source, the copy and the CSV file; the script stops when they differ.
"""
from __future__ import annotations

import argparse
import csv
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from bq_common import BigQuery, control_numbers  # noqa: E402


def show(label: str, numbers: dict) -> None:
    printed = dict(numbers)
    count, digest = printed.pop("fingerprint")
    printed["fingerprint"] = f"{count} rows, sha256 {digest[:16]}"
    print(f"{label}: {printed}")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--source', required=True, help='project:dataset.table')
    parser.add_argument('--copy-to', help='project:dataset.table for the copy (optional)')
    parser.add_argument('--csv', type=Path, help='CSV snapshot of the source rows (optional)')
    parser.add_argument('--account', help='gcloud account (default: the active one)')
    args = parser.parse_args(argv)
    bq = BigQuery(account=args.account)

    source_meta = bq.table(args.source)
    fields, source_rows = bq.rows(args.source)
    source = control_numbers(fields, source_rows, source_meta)
    show("source", source)
    print("schema:", [(f['name'], f['type']) for f in source_meta['schema']['fields']])

    if args.copy_to:
        if bq.table_exists(args.copy_to):
            raise SystemExit(f"{args.copy_to} already exists — not overwriting a backup")
        job = bq.copy_table(args.source, args.copy_to, f"nps_backup_copy_{int(time.time())}")
        print("copy job:", job['jobReference']['jobId'], job['status'].get('state'))
        copy_meta = bq.table(args.copy_to)
        copy_fields, copy_rows = bq.rows(args.copy_to)
        copy = control_numbers(copy_fields, copy_rows, copy_meta)
        show("copy", copy)
        if copy_meta['schema'] != source_meta['schema']:
            raise SystemExit("schema of the copy differs from the source")
        if copy != source:
            raise SystemExit("control numbers of the copy differ from the source")
        print("copy verified: schema and control numbers equal the source")

    if args.csv:
        args.csv.parent.mkdir(parents=True, exist_ok=True)
        with open(args.csv, 'w', newline='', encoding='utf-8') as fh:
            writer = csv.writer(fh)
            writer.writerow(fields)
            writer.writerows(source_rows)
        with open(args.csv, newline='', encoding='utf-8') as fh:
            reader = csv.reader(fh)
            csv_fields = next(reader)
            csv_rows = [[None if v == '' else v for v in row] for row in reader]
        snapshot = control_numbers(csv_fields, csv_rows, source_meta)
        show("csv", snapshot)
        if snapshot != source:
            raise SystemExit("control numbers of the CSV snapshot differ from the source")
        print(f"CSV snapshot verified: {args.csv}")
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
