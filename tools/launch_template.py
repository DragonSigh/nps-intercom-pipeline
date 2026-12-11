#!/usr/bin/env python3
"""Launch the NPS Flex Template through the Dataflow REST API — for rehearsals and backfills.

    python tools/launch_template.py --env-file /path/to/.env --start-date 2026-11-01 --end-date 2026-12-01 \
        --target-table healbe-1071:staging.nps_rehearsal_202611 [--no-sheets] [--no-chat] [--launch] [--wait]

Without --launch the request only validates the template and the parameters (validateOnly): no job starts.
The Intercom key is read from INTERCOM_API_KEY in --env-file into memory and goes into the request body only:
it is not accepted on the command line and is never printed or written.
--no-sheets sends an empty spreadsheet_id (no Google Sheets write); --no-chat sends fetch_chat_reviews=false.
Extra template parameters: --param name=value (period_type, period_offset, debug, credentials_path, ...).
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time

import requests

TERMINAL = {"JOB_STATE_DONE", "JOB_STATE_FAILED", "JOB_STATE_CANCELLED", "JOB_STATE_UPDATED", "JOB_STATE_DRAINED"}


def token(account: str | None) -> str:
    """Access token of the gcloud account (the active one when no account is given)."""
    command = ["gcloud", "auth", "print-access-token"] + ([f"--account={account}"] if account else [])
    result = subprocess.run(command, capture_output=True, text=True, timeout=60, check=True)
    return result.stdout.strip()


def env_value(path: str, name: str) -> str:
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line.startswith(name + "="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise SystemExit(f"{name} not found in {path}")


def jobs(api: str, tok: str, params: dict) -> list[dict]:
    response = requests.get(f"{api}/jobs", headers={"Authorization": f"Bearer {tok}"}, params=params, timeout=60)
    response.raise_for_status()
    return response.json().get("jobs", [])


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--env-file', required=True, help='file with INTERCOM_API_KEY (read into memory only)')
    parser.add_argument('--target-table', required=True, help='project:dataset.table for the NPS rows')
    parser.add_argument('--start-date', help='template start_date, YYYY-MM-DD')
    parser.add_argument('--end-date', help='template end_date, YYYY-MM-DD (exclusive)')
    parser.add_argument('--param', action='append', default=[], help='extra template parameter name=value')
    parser.add_argument('--no-sheets', action='store_true',
                        help='empty spreadsheet_id: no Google Sheets write (the default when no --param spreadsheet_id is given)')
    parser.add_argument('--no-chat', action='store_true', help='fetch_chat_reviews=false: no conversation search')
    parser.add_argument('--job-name', default='nps-intercom-manual', help='Dataflow job name prefix')
    parser.add_argument('--account', help='gcloud account to launch with (default: the active one)')
    parser.add_argument('--project', default='healbe-1071')
    parser.add_argument('--region', default='us-central1')
    parser.add_argument('--template', default='gs://healbe_analytics/templates/nps_intercom_pipeline.json')
    parser.add_argument('--max-workers', type=int, default=1)
    parser.add_argument('--launch', action='store_true', help='start the job (without it: validateOnly)')
    parser.add_argument('--wait', action='store_true', help='poll the started job until it finishes')
    parser.add_argument('--wait-minutes', type=int, default=120)
    args = parser.parse_args(argv)

    api = f"https://dataflow.googleapis.com/v1b3/projects/{args.project}/locations/{args.region}"
    api_key = env_value(args.env_file, "INTERCOM_API_KEY")
    parameters = {"api_key": api_key, "target_table": args.target_table,
                  "period_type": "monthly", "period_offset": "1", "debug": "false",
                  "spreadsheet_id": "" if args.no_sheets else None, "fetch_chat_reviews": "false" if args.no_chat else "true"}
    for date_name, value in (("start_date", args.start_date), ("end_date", args.end_date)):
        if value:
            parameters[date_name] = value
    for item in args.param:
        name, value = item.split("=", 1)
        parameters[name] = value
    if (args.start_date is None) != (args.end_date is None):
        raise SystemExit("--start-date and --end-date must be given together")
    parameters = {name: value for name, value in parameters.items() if value is not None}

    tok = token(args.account)
    active = [j for j in jobs(api, tok, {"filter": "ACTIVE", "pageSize": 200})
              if (j.get("name") or "").startswith(args.job_name)]
    if active:
        raise SystemExit("an active job with this name prefix already exists — launch postponed: "
                         + ", ".join(f"{j.get('name')} ({j.get('state')})" for j in active))

    job_name = f"{args.job_name}-{time.strftime('%Y%m%d-%H%M%S')}"
    body = {"launchParameter": {
        "jobName": job_name,
        "containerSpecGcsPath": args.template,
        "parameters": parameters,
        "environment": {"maxWorkers": args.max_workers},
    }}
    shown = {name: ("***" if name == "api_key" else value) for name, value in parameters.items()}
    print("parameters:", json.dumps(shown, ensure_ascii=False), "| job:", job_name, "| maxWorkers:", args.max_workers)

    response = requests.post(f"{api}/flexTemplates:launch", headers={"Authorization": f"Bearer {tok}"}, json=body,
                             timeout=180, params=None if args.launch else {"validateOnly": "true"})
    if response.status_code != 200:
        raise SystemExit(f"HTTP {response.status_code}: {response.text.replace(api_key, '***')[:600]}")
    if not args.launch:
        print("validation passed (validateOnly), no job was started")
        return 0

    job = response.json().get("job", {})
    print("started:", json.dumps({k: job.get(k) for k in ("id", "name", "state", "createTime")}, ensure_ascii=False))
    if not args.wait:
        return 0

    tok_at, last = time.time(), None
    deadline = time.time() + args.wait_minutes * 60
    while time.time() < deadline:
        if time.time() - tok_at > 40 * 60:
            tok, tok_at = token(args.account), time.time()
        response = requests.get(f"{api}/jobs/{job['id']}", headers={"Authorization": f"Bearer {tok}"}, timeout=60)
        if response.status_code == 401:
            tok, tok_at = token(args.account), time.time()
            continue
        response.raise_for_status()
        state = response.json().get("currentState")
        if state != last:
            print(time.strftime("%Y-%m-%d %H:%M:%S"), state, flush=True)
            last = state
        if state in TERMINAL:
            info = response.json()
            print(json.dumps({k: info.get(k) for k in ("id", "name", "currentState", "createTime", "startTime", "endTime")},
                             ensure_ascii=False))
            error = info.get("errorMessage") or {}
            if error:
                print("errorMessage:", json.dumps(error, ensure_ascii=False).replace(api_key, "***")[:600])
            return 0 if state == "JOB_STATE_DONE" else 1
        time.sleep(30)
    print("TIMEOUT: the job did not finish within the waiting time", flush=True)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
