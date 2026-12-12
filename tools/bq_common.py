"""Shared helpers for the BigQuery tools: REST calls, table rows, control numbers."""
from __future__ import annotations

import hashlib
import json
import subprocess
import time

import requests

API = "https://bigquery.googleapis.com/bigquery/v2"


class BigQuery:
    """BigQuery REST v2 client with the access token of a gcloud account (taken into memory, never printed)."""

    def __init__(self, project: str = "healbe-1071", account: str | None = None, timeout: int = 120):
        command = ["gcloud", "auth", "print-access-token"] + ([f"--account={account}"] if account else [])
        self._token = subprocess.run(command, capture_output=True, text=True, timeout=60, check=True).stdout.strip()
        self.project = project
        self.timeout = timeout

    def _call(self, method: str, path: str, body: dict | None = None, params: dict | None = None) -> dict:
        response = requests.request(method, API + path, headers={"Authorization": f"Bearer {self._token}"},
                                    json=body, params=params, timeout=self.timeout)
        if response.status_code >= 400:
            try:
                message = response.json()["error"]["message"]
            except Exception:
                message = response.text[:400]
            raise SystemExit(f"BigQuery {method} {path} -> HTTP {response.status_code}: {message[:500]}")
        return response.json() if response.content else {}

    def split(self, table: str) -> dict:
        project, rest = table.split(":", 1)
        dataset, table_id = rest.split(".", 1)
        return {"projectId": project, "datasetId": dataset, "tableId": table_id}

    def table(self, table: str) -> dict:
        ref = self.split(table)
        return self._call("GET", f"/projects/{ref['projectId']}/datasets/{ref['datasetId']}/tables/{ref['tableId']}")

    def table_exists(self, table: str) -> bool:
        ref = self.split(table)
        response = requests.get(
            f"{API}/projects/{ref['projectId']}/datasets/{ref['datasetId']}/tables/{ref['tableId']}",
            headers={"Authorization": f"Bearer {self._token}"}, timeout=self.timeout)
        return response.status_code == 200

    def rows(self, table: str) -> tuple[list[str], list[list]]:
        """All rows of a table as (column names, list of value lists); NULL becomes None."""
        ref = self.split(table)
        fields = [f["name"] for f in self.table(table)["schema"]["fields"]]
        out, token = [], None
        while True:
            params = {"maxResults": 10000}
            if token:
                params["pageToken"] = token
            data = self._call("GET", f"/projects/{ref['projectId']}/datasets/{ref['datasetId']}/tables/{ref['tableId']}/data",
                              params=params)
            for row in data.get("rows", []):
                out.append([None if c.get("v") is None else c["v"] for c in row["f"]])
            token = data.get("pageToken")
            if not token:
                return fields, out

    def copy_table(self, source: str, destination: str, job_id: str) -> dict:
        """Copy job with WRITE_EMPTY: an existing destination is never overwritten."""
        job = self._call("POST", f"/projects/{self.project}/jobs", {
            "configuration": {"copy": {"sourceTable": self.split(source), "destinationTable": self.split(destination),
                                       "writeDisposition": "WRITE_EMPTY"}},
            "jobReference": {"projectId": self.project, "jobId": job_id}})
        return self.wait_job(job)

    def run_script(self, sql: str, job_id: str | None = None, max_bytes: str = "0") -> dict:
        """Run a query job to completion and return the job resource (stops on errorResult)."""
        configuration = {"query": {"query": sql, "useLegacySql": False, "maximumBytesBilled": max_bytes,
                                   "priority": "INTERACTIVE"}}
        body = {"configuration": configuration}
        if job_id:
            body["jobReference"] = {"projectId": self.project, "jobId": job_id}
        return self.wait_job(self._call("POST", f"/projects/{self.project}/jobs", body))

    def wait_job(self, job: dict) -> dict:
        reference = job["jobReference"]
        path = f"/projects/{reference['projectId']}/jobs/{reference['jobId']}"
        while job.get("status", {}).get("state") != "DONE":
            time.sleep(3)
            job = self._call("GET", path, params={"projection": "FULL"})
        error = job.get("status", {}).get("errorResult")
        if error:
            raise SystemExit(f"BigQuery job {reference['jobId']} failed: {error.get('reason')} {error.get('message')}")
        return job

    def load_ndjson(self, table: str, data: bytes, schema: dict, write_disposition: str = "WRITE_APPEND", job_id: str | None = None) -> dict:
        """Load newline-delimited JSON into the table with the given schema; returns the finished job."""
        reference = self.split(table)
        boundary = "nps-reviews-" + hashlib.sha256(data).hexdigest()[:16]
        metadata = {"configuration": {"load": {
            "destinationTable": reference, "sourceFormat": "NEWLINE_DELIMITED_JSON", "autodetect": False,
            "writeDisposition": write_disposition, "schema": schema}},
            "jobReference": {"projectId": self.project, "jobId": job_id or f"nps_reviews_load_{int(time.time())}"}}
        body = (f"--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n".encode()
                + json.dumps(metadata).encode()
                + f"\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n".encode()
                + data + f"\r\n--{boundary}--\r\n".encode())
        response = requests.post(
            f"https://bigquery.googleapis.com/upload/bigquery/v2/projects/{self.project}/jobs?uploadType=multipart",
            headers={"Authorization": f"Bearer {self._token}", "Content-Type": f"multipart/related; boundary={boundary}"},
            data=body, timeout=self.timeout)
        if response.status_code >= 400:
            try:
                message = response.json()["error"]["message"]
            except Exception:
                message = response.text[:400]
            raise SystemExit(f"BigQuery load into {table} -> HTTP {response.status_code}: {message[:500]}")
        return self.wait_job(response.json())

    def dry_run(self, sql: str, max_bytes: str = "0") -> dict:
        return self._call("POST", f"/projects/{self.project}/queries", {
            "kind": "bigquery#queryRequest", "query": sql, "useLegacySql": False, "timeoutMs": 60000,
            "maximumBytesBilled": max_bytes, "dryRun": True})


def fingerprint(fields: list[str], rows: list[list], key_columns: tuple[str, ...] = ("month", "country")) -> tuple[int, str]:
    """(row count, sha256) of the rows sorted by the key columns (by all columns when a key is missing)."""
    if all(column in fields for column in key_columns):
        order = [fields.index(column) for column in key_columns]
        ordered = sorted(rows, key=lambda r: tuple((r[i] is None, str(r[i])) for i in order))
    else:
        ordered = sorted(rows, key=lambda r: tuple((v is None, str(v)) for v in r))
    digest = hashlib.sha256(json.dumps([fields, ordered], ensure_ascii=False).encode()).hexdigest()
    return len(ordered), digest


def control_numbers(fields: list[str], rows: list[list], meta: dict, key_columns: tuple[str, ...] = ("month", "country")) -> dict:
    """Rows, distinct keys, key range, sums of the numeric columns and the fingerprint of the sorted rows."""
    types = {field["name"]: field["type"] for field in meta["schema"]["fields"]}
    numbers = {"rows": len(rows)}
    if all(column in fields for column in key_columns):
        keys = sorted({tuple(r[fields.index(c)] for c in key_columns) for r in rows})
        numbers["distinct_keys"] = len(keys)
        numbers["key_first"] = keys[0] if keys else None
        numbers["key_last"] = keys[-1] if keys else None
    for name, kind in types.items():
        if kind in ("INTEGER", "INT64", "FLOAT", "FLOAT64"):
            numbers[f"sum_{name}"] = sum(float(r[fields.index(name)] or 0) for r in rows)
    numbers["fingerprint"] = fingerprint(fields, rows, key_columns)
    return numbers
