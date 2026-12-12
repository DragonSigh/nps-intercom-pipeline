#!/usr/bin/env python3
"""Replace the rows of a month range in a BigQuery table with the rows of a verified draft table — in one transaction.

    HTTPS_PROXY=http://127.0.0.1:1082 python tools/bq_replace_rows.py \
        --target healbe-1071:backend.nps_metrics \
        --draft healbe-1071:staging.nps_backfill_202506_202611 \
        --from 2025-06 --to 2026-11 \
        --backup healbe-1071:staging.nps_metrics_backup_20261211 [--execute] [--account A]

Without --execute the script runs the checks and a dry run only. With --execute it runs

    BEGIN TRANSACTION;
    DELETE FROM <target> WHERE month BETWEEN <from> AND <to>;
    INSERT INTO <target> (columns) SELECT columns FROM <draft> WHERE month BETWEEN <from> AND <to>;
    COMMIT;

and verifies the result: the rows of the range equal the draft, the rows outside the range equal
the backup, the row count is backup − backup range + draft range, no duplicate key in the range.
The draft must have the schema of the target. Rows of the draft outside the range are not inserted.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from bq_common import BigQuery, control_numbers, fingerprint  # noqa: E402

KEY = ("month", "country")


def in_range(month: str | None, first: str, last: str) -> bool:
    return month is not None and first <= month <= last


def show(label: str, numbers: dict) -> None:
    printed = dict(numbers)
    count, digest = printed.pop("fingerprint")
    printed["fingerprint"] = f"{count} rows, sha256 {digest[:16]}"
    print(f"{label}: {printed}")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--target', required=True, help='project:dataset.table to change')
    parser.add_argument('--draft', required=True, help='project:dataset.table with the verified rows')
    parser.add_argument('--from', dest='first', required=True, help='first month of the range, YYYY-MM')
    parser.add_argument('--to', dest='last', required=True, help='last month of the range, YYYY-MM (inclusive)')
    parser.add_argument('--backup', required=True, help='project:dataset.table with the copy of the target taken before')
    parser.add_argument('--execute', action='store_true', help='run the transaction; without it: checks and dry run')
    parser.add_argument('--account', help='gcloud account (default: the active one)')
    args = parser.parse_args(argv)
    if args.first > args.last:
        raise SystemExit("--from must not be after --to")
    bq = BigQuery(account=args.account)

    target_meta, draft_meta, backup_meta = bq.table(args.target), bq.table(args.draft), bq.table(args.backup)
    schema = target_meta['schema']
    if draft_meta['schema'] != schema or backup_meta['schema'] != schema:
        raise SystemExit("the draft and the backup must have the schema of the target")
    columns = [f['name'] for f in schema['fields']]
    month = columns.index('month')
    fields, target_rows = bq.rows(args.target)
    backup_fields, backup_rows = bq.rows(args.backup)
    draft_fields, draft_rows = bq.rows(args.draft)
    target_all = control_numbers(fields, target_rows, target_meta)
    backup_all = control_numbers(backup_fields, backup_rows, backup_meta)
    show("target", target_all)
    show("backup", backup_all)

    # 1. nothing changed since the backup
    if target_all != backup_all:
        raise SystemExit("target differs from the backup — take a fresh backup first")

    # 2. the draft range rows: unique keys, nothing unexpected
    draft_in = [r for r in draft_rows if in_range(r[month], args.first, args.last)]
    draft_out = [r for r in draft_rows if not in_range(r[month], args.first, args.last)]
    keys = [tuple(r[columns.index(c)] for c in KEY) for r in draft_in]
    if len(keys) != len(set(keys)):
        raise SystemExit(f"duplicate keys in the draft: {sorted({k for k in keys if keys.count(k) > 1})}")
    if any(None in r for r in draft_in):
        raise SystemExit("NULL values in the draft rows of the range")
    draft_range = control_numbers(fields, draft_in, target_meta)
    show(f"draft rows {args.first}..{args.last}", draft_range)
    if draft_out:
        print(f"note: {len(draft_out)} draft rows outside the range are not inserted "
              f"({sorted({r[month] for r in draft_out})})")

    # 3. what the transaction will do
    target_in = [r for r in target_rows if in_range(r[month], args.first, args.last)]
    target_out = [r for r in target_rows if not in_range(r[month], args.first, args.last)]
    print(f"plan: delete {len(target_in)} rows of the range, insert {len(draft_in)} rows; "
          f"{len(target_out)} rows outside the range stay; table rows {len(target_rows)} -> "
          f"{len(target_out) + len(draft_in)}")
    if not draft_in:
        raise SystemExit("the draft has no rows in the range — nothing to insert")

    target_ref, draft_ref = f"`{args.target.replace(':', '.')}`", f"`{args.draft.replace(':', '.')}`"
    column_list = ', '.join(columns)
    where = f"month BETWEEN '{args.first}' AND '{args.last}'"
    script = (f"BEGIN TRANSACTION;\nDELETE FROM {target_ref} WHERE {where};\n"
              f"INSERT INTO {target_ref} ({column_list}) SELECT {column_list} FROM {draft_ref} WHERE {where};\n"
              f"COMMIT;")
    print("script:\n" + script)

    # 4. dry run (also proves the right to modify the target without writing)
    try:
        result = bq.dry_run(script, max_bytes="1000000000")
        print(f"dry run of the transaction: OK, {result.get('totalBytesProcessed')} bytes")
    except SystemExit as error:
        print(f"dry run of the whole script not possible ({str(error)[:120]}); dry-running the statements separately")
        for statement in (f"DELETE FROM {target_ref} WHERE {where}", f"SELECT {column_list} FROM {draft_ref} WHERE {where}"):
            result = bq.dry_run(statement, max_bytes="1000000000")
            print(f"dry run OK: {statement[:90]}... ({result.get('totalBytesProcessed')} bytes)")
    if not args.execute:
        print("checks passed; rerun with --execute to replace the rows")
        return 0

    # 5. the transaction
    job = bq.run_script(script, job_id=f"nps_replace_{args.first}_{args.last}_{int(time.time())}", max_bytes="1000000000")
    print("transaction job:", job['jobReference']['jobId'], job['status'].get('state'))

    # 6. verification
    fields, after_rows = bq.rows(args.target)
    after_in = [r for r in after_rows if in_range(r[month], args.first, args.last)]
    after_out = [r for r in after_rows if not in_range(r[month], args.first, args.last)]
    problems = []
    if fingerprint(fields, after_in) != fingerprint(fields, draft_in):
        problems.append("rows of the range differ from the draft")
    if fingerprint(fields, after_out) != fingerprint(fields, target_out):
        problems.append("rows outside the range differ from the state before")
    if len(after_rows) != len(target_out) + len(draft_in):
        problems.append(f"row count is {len(after_rows)}, expected {len(target_out) + len(draft_in)}")
    after_keys = [tuple(r[columns.index(c)] for c in KEY) for r in after_in]
    if len(after_keys) != len(set(after_keys)):
        problems.append("duplicate keys in the range after the replacement")
    show("target after", control_numbers(fields, after_rows, target_meta))
    if problems:
        raise SystemExit("VERIFICATION FAILED: " + "; ".join(problems))
    print(f"verified: rows of the range equal the draft ({len(after_in)}), rows outside unchanged ({len(after_out)}), "
          f"total {len(after_rows)}, no duplicates")
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
