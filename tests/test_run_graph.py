"""Граф целиком на DirectRunner: при пустом spreadsheet_id ветки записи в лист нет и джоба не падает."""
import sys
from pathlib import Path

import apache_beam as beam
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import nps_intercom  # noqa: E402


class NoFetch(beam.DoFn):
    def process(self, _):
        return []


class NoBigQuery(beam.PTransform):
    def expand(self, pcoll):
        return pcoll | beam.Map(lambda row: None)


def test_empty_spreadsheet_id_builds_no_sheet_branch_and_the_job_succeeds(monkeypatch):
    touched = []
    monkeypatch.setattr(nps_intercom, 'FetchIntercomData', lambda *a, **k: NoFetch())
    monkeypatch.setattr(nps_intercom, 'WriteToBigQuery', lambda *a, **k: NoBigQuery())
    monkeypatch.setattr(nps_intercom, 'ReplaceMonths', lambda *a, **k: NoFetch())
    monkeypatch.setattr(nps_intercom, 'ReplaceReviews', lambda *a, **k: NoFetch())
    monkeypatch.setattr(nps_intercom, 'WriteReviewsToSheets',
                        lambda *a, **k: touched.append('WriteReviewsToSheets'))
    monkeypatch.setattr(nps_intercom, 'write_to_sheets', lambda *a, **k: touched.append('write_to_sheets'))
    monkeypatch.setattr(nps_intercom, 'sheets_credentials', lambda *a, **k: touched.append('sheets_credentials'))
    argv = ['--api_key=x', '--target_table=p:d.t', '--spreadsheet_id=', '--reviews_table=p:d.r',
            '--restate_months=3', '--runner=DirectRunner', '--project=p', '--region=us-central1']
    nps_intercom.run(argv)          # builds the graph and runs it: no exception
    assert touched == []


def test_a_set_spreadsheet_id_builds_the_sheet_branch(monkeypatch):
    built = []
    monkeypatch.setattr(nps_intercom, 'FetchIntercomData', lambda *a, **k: NoFetch())
    monkeypatch.setattr(nps_intercom, 'WriteToBigQuery', lambda *a, **k: NoBigQuery())

    class Sentinel(Exception):
        pass

    def no_fetch(*a, **k):
        built.append(a)
        raise Sentinel          # stop before running: the branch is built, that is what matters here

    monkeypatch.setattr(nps_intercom, 'WriteReviewsToSheets', no_fetch)
    argv = ['--api_key=x', '--target_table=p:d.t', '--spreadsheet_id=sheet-1', '--runner=DirectRunner']
    with pytest.raises(Sentinel):
        nps_intercom.run(argv)
    assert len(built) == 1 and built[0][0] == 'sheet-1'
