#!/usr/bin/env python3
"""Offline check of the NPS pipeline logic on Intercom exports already on disk — without Dataflow and Intercom.

The rows are read exactly as IntercomService.download_export_results reads them (CSV files with NPS question
columns), answers are parsed with survey_answers and aggregated by the CalculateNPS DoFn in the mode of a real run:

    default                  date range [start, end): every whole month of the range, as with --start_date/--end_date
    --monthly-run            one period of the regular monthly job (run_period = month of start)
    --debug                  no period filter

With --reference the result is compared with a reference CSV that has the columns
locale, month, answered, promoters, passives, detractors (locale ALL is ignored; a locale maps to a country:
RU -> RU, EN -> US, JP -> JP, or --locale-country X=Y).

Usage (from the repository root; the interpreter needs apache_beam, e.g. the one the tests run with):
    python tools/offline_check.py --start 2025-06-01 --end 2026-12-01 \
        --export /path/to/export_root [/path/to/another_export_root ...] \
        --reference nps_monthly.csv [nps_monthly_prev.csv ...] [--json result.json]

An export path is a folder with the CSV files of one export, or a folder of exports (each in <name>/csv/).
Exit code: 0 when there is nothing to compare or every compared row matches, 1 on a mismatch.
"""
from __future__ import annotations

import argparse
import csv
import glob
import json
import logging
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

try:
    import googleapiclient.discovery  # noqa: F401
except ModuleNotFoundError:  # the check never touches Google Sheets; a local interpreter may lack the client
    import types
    stubs = {name: types.ModuleType(name) for name in ("googleapiclient", "googleapiclient.discovery")}
    stubs["googleapiclient.discovery"].build = lambda *args, **kwargs: None
    sys.modules.update(stubs)

from nps_intercom import (  # noqa: E402
    CalculateNPS, NPS_SURVEYS, group_by_country, oneoff_receipt_ids, period_selection, rows_from_csv,
    split_into_windows, survey_answers,
)

LOCALE_TO_COUNTRY = {'RU': 'RU', 'EN': 'US', 'JP': 'JP'}


def csv_files(path: Path) -> list[Path]:
    """CSV files of one export folder, or of every <export>/csv/ folder below an export root."""
    own = sorted(path.glob('*.csv'))
    if own:
        return own
    nested = sorted(path.glob('*/csv/*.csv'))
    if not nested:
        raise SystemExit(f"{path}: no CSV files and no <export>/csv/ folders")
    return nested


def read_rows(paths: list[Path]) -> tuple[list[dict], set[str]]:
    """What IntercomService.download_export_results returns for the files: answer rows and the receipt
    ids of the one-off surveys (from the receipt files)."""
    rows, receipt_ids, files = [], set(), Counter()
    for path in paths:
        raw = path.read_bytes()
        part, part_ids = rows_from_csv(raw), oneoff_receipt_ids(raw)
        if part or part_ids:
            files[path.parent.parent.name if path.parent.name == 'csv' else path.parent.name] += 1
        rows.extend(part)
        receipt_ids |= part_ids
    for name, count in sorted(files.items()):
        print(f"files with answer rows or one-off receipts: {name}: {count}")
    return rows, receipt_ids


def run_logic(answers: list[dict], period_type: str, run_period: str | None, months: list[str] | None) -> list[dict]:
    """What run() computes after FetchIntercomData: CalculateNPS per country → rows for BigQuery."""
    out = []
    for region, results in group_by_country(answers).items():
        for kind, payload in CalculateNPS(period_type, run_period, months).process({'region': region, 'results': results}):
            if kind == 'nps':
                out.append(payload._asdict())
    return sorted(out, key=lambda r: (r['month'], r['country']))


def read_reference(paths: list[Path], locale_to_country: dict) -> dict[tuple[str, str], tuple[int, int, int, int]]:
    reference = {}
    for path in paths:
        with open(path, newline='', encoding='utf-8') as fh:
            for row in csv.DictReader(fh):
                country = locale_to_country.get(row['locale'])
                if not country:
                    continue
                key = (row['month'], country)
                values = (int(row['answered']), int(row['promoters']), int(row['passives']), int(row['detractors']))
                if key in reference and reference[key] != values:
                    raise SystemExit(f"reference conflict for {key}: {reference[key]} vs {values}")
                reference[key] = values
    return reference


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--start', required=True, help='range start, YYYY-MM-DD')
    parser.add_argument('--end', required=True, help='range end, exclusive, YYYY-MM-DD')
    parser.add_argument('--export', action='append', default=[], type=Path, help='export folder or folder of exports')
    parser.add_argument('--reference', action='append', default=[], type=Path, help='reference CSV (locale, month, answered, ...)')
    parser.add_argument('--locale-country', action='append', default=[], help='extra locale→country mapping for the reference, X=Y')
    parser.add_argument('--monthly-run', action='store_true', help='emulate the regular monthly job instead of a date range')
    parser.add_argument('--debug', action='store_true', help='no period filter')
    parser.add_argument('--period_type', default='monthly', choices=['monthly', 'quarterly'])
    parser.add_argument('--json', type=Path, help='write the comparison as JSON')
    args = parser.parse_args(argv)
    logging.disable(logging.INFO)

    locale_to_country = dict(LOCALE_TO_COUNTRY)
    for mapping in args.locale_country:
        locale, country = mapping.split('=')
        locale_to_country[locale] = country

    run_period, months = period_selection(args.start, args.end, not args.monthly_run, args.debug, args.period_type)
    files = [f for path in args.export for f in csv_files(path)]
    print(f"range {args.start}..{args.end}; export windows for Dataflow: {split_into_windows(args.start, args.end)}")
    print(f"mode: {'debug, no period filter' if args.debug else 'monthly job, period ' + str(run_period) if run_period else 'date range, months ' + str(months)}")
    print(f"CSV files on disk: {len(files)} from {len(args.export)} export path(s)")
    rows, oneoff_receipt_ids = read_rows(files)
    print(f"rows with NPS question columns: {len(rows)}; receipts of the one-off surveys: {len(oneoff_receipt_ids)}")

    answers = survey_answers(rows, oneoff_receipt_ids)
    print(f"survey answers with a score and received_at: {len(answers)}")
    outside = sorted({a['date'].strftime('%Y-%m') for a in answers} - set(months or [])) if months else []
    result = run_logic(answers, args.period_type, run_period, months)
    by_month = Counter()
    for r in result:
        by_month[r['month']] += r['total']

    reference = read_reference(args.reference, locale_to_country) if args.reference else {}
    ref_months = {m for m, _ in reference} if reference else set()

    def in_scope(month: str) -> bool:
        return (month in months) if months else (month == run_period) if run_period else True

    print(f"\n{'month':7} {'country':7} {'total':>6} {'prom':>5} {'neu':>5} {'det':>5}   reference (total/prom/neu/det)")
    mismatched = compared = 0
    report = []
    keys_result = {(r['month'], r['country']) for r in result}
    for key in sorted(k for k in keys_result | set(reference) if in_scope(k[0])):
        month, country = key
        got = next((r for r in result if (r['month'], r['country']) == key), None)
        mine = (got['total'], got['promoters'], got['neutral'], got['detractors']) if got else None
        if reference and (key in reference or month in ref_months):
            compared += 1
            ok = mine == reference.get(key)
            mismatched += not ok
            verdict = 'OK' if ok else 'MISMATCH'
            print(f"{month:7} {country:7} {str(mine[0]) if mine else '-':>6} {str(mine[1]) if mine else '-':>5} "
                  f"{str(mine[2]) if mine else '-':>5} {str(mine[3]) if mine else '-':>5}   {reference.get(key, 'missing')}  {verdict}")
            report.append({'month': month, 'country': country, 'pipeline': mine, 'reference': reference.get(key), 'ok': ok})
        else:
            print(f"{month:7} {country:7} {str(mine[0]) if mine else '-':>6} {str(mine[1]) if mine else '-':>5} "
                  f"{str(mine[2]) if mine else '-':>5} {str(mine[3]) if mine else '-':>5}   {'(month not in the reference files)' if reference else ''}")
    skipped = [r for r in result if not in_scope(r['month'])]
    if skipped:
        print(f"rows outside the reported months, not written: {[(r['month'], r['country'], r['total']) for r in skipped]}")
    print(f"\nanswers per month: {dict(sorted(by_month.items()))}")
    if outside:
        print(f"answers with received_at outside the reported months (filtered out): {outside}")
    if reference:
        print(f"compared {compared} month x country rows against {len(args.reference)} reference file(s): "
              f"{compared - mismatched} match, {mismatched} mismatch")
    if args.json:
        args.json.write_text(json.dumps({'start': args.start, 'end': args.end, 'run_period': run_period, 'months': months,
                                         'rows': result, 'comparison': report, 'compared': compared, 'mismatched': mismatched},
                                        ensure_ascii=False, indent=1), encoding='utf-8')
        print(f"written {args.json}")
    return 1 if mismatched else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
