"""Дозалив поздних ответов: ежемесячная джоба с --restate_months пересчитывает N предыдущих месяцев и
перезаписывает их в целевой таблице одной транзакцией (DELETE + INSERT)."""
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nps_intercom import (  # noqa: E402
    ReplaceMonths, bq_table_ref, create_nps_table_script, restate_period, replace_months_script, shift_month,
    split_into_windows,
)


def row(month, country='RU', total=10, promoters=5, neutral=3, detractors=2):
    return {'month': month, 'country': country, 'total': total, 'promoters': promoters, 'neutral': neutral,
            'detractors': detractors}


class FakeClient:
    def __init__(self):
        self.queries = []

    def query(self, sql):
        self.queries.append(sql)
        return SimpleNamespace(result=lambda: None)


def test_shift_month():
    assert shift_month('2026-01', -1) == '2025-12'
    assert shift_month('2025-12', 1) == '2026-01'
    assert shift_month('2026-11', -12) == '2025-11'


def test_restate_period_covers_the_month_and_the_months_before_it():
    assert restate_period(1, 3, today=date(2027, 1, 15)) == ('2026-09-01', '2027-01-15',
                                                             ['2026-09', '2026-10', '2026-11', '2026-12'])
    assert restate_period(1, 1, today=date(2026, 12, 12)) == ('2026-10-01', '2026-12-12', ['2026-10', '2026-11'])
    assert restate_period(2, 2, today=date(2027, 1, 31)) == ('2026-09-01', '2027-01-31', ['2026-09', '2026-10', '2026-11'])
    # a scheduled run on the first day of a month: the export ends on that day, as the plain monthly job does
    assert restate_period(1, 3, today=date(2027, 1, 1))[1] == '2027-01-01'


def test_restate_period_needs_at_least_one_month():
    with pytest.raises(ValueError):
        restate_period(1, 0, today=date(2027, 1, 15))


def test_restate_range_is_fetched_in_windows_of_90_days():
    assert split_into_windows('2026-09-01', '2027-01-15') == [('2026-09-01', '2026-11-30'), ('2026-11-30', '2027-01-15')]


def test_bq_table_ref():
    assert bq_table_ref('healbe-1071:staging.nps_metrics') == '`healbe-1071.staging.nps_metrics`'


def test_replace_months_script_is_one_transaction():
    script = replace_months_script('healbe-1071:staging.t', ['2026-10', '2026-11'],
                                   [row('2026-10'), row('2026-11', country='US', total=33, promoters=14, neutral=8, detractors=11)])
    lines = script.split('\n')
    assert lines[0] == 'BEGIN TRANSACTION;' and lines[-1] == 'COMMIT;'
    assert lines[1] == "DELETE FROM `healbe-1071.staging.t` WHERE month IN ('2026-10', '2026-11');"
    assert lines[2] == 'INSERT INTO `healbe-1071.staging.t` (month, country, total, promoters, neutral, detractors) VALUES'
    assert lines[3] == "('2026-10', 'RU', 10, 5, 3, 2),"
    assert lines[4] == "('2026-11', 'US', 33, 14, 8, 11);"
    assert 'CREATE TABLE' not in script


def test_replace_months_script_without_rows_only_deletes():
    script = replace_months_script('p:d.t', ['2026-10'], [])
    assert script == "BEGIN TRANSACTION;\nDELETE FROM `p.d.t` WHERE month IN ('2026-10');\nCOMMIT;"


def test_replace_months_script_rejects_bad_values():
    with pytest.raises(ValueError):
        replace_months_script('p:d.t', ['2026-10'], [row('2026-11')])          # a month outside the replaced ones
    with pytest.raises(ValueError):
        replace_months_script('p:d.t', ['2026-10'], [row('2026-10', country="RU'); DROP TABLE x")])
    with pytest.raises(ValueError):
        replace_months_script('p:d.t', ["2026-10') OR 1=1 --"], [])


def test_create_nps_table_script():
    assert create_nps_table_script('p:d.t') == (
        'CREATE TABLE IF NOT EXISTS `p.d.t` (month STRING, country STRING, total INT64, promoters INT64, '
        'neutral INT64, detractors INT64)')


def test_replace_months_dofn_creates_the_table_then_replaces_in_one_transaction():
    client = FakeClient()
    results = list(ReplaceMonths('p:d.t', ['2026-11'], client_factory=lambda: client).process([row('2026-11')]))
    assert results == [{'months': ['2026-11'], 'rows_written': 1}]
    assert len(client.queries) == 2
    assert client.queries[0].startswith('CREATE TABLE IF NOT EXISTS `p.d.t`')
    assert client.queries[1].startswith('BEGIN TRANSACTION;') and "('2026-11', 'RU', 10, 5, 3, 2);" in client.queries[1]


def test_replace_months_dofn_with_no_rows_still_clears_the_months():
    client = FakeClient()
    results = list(ReplaceMonths('p:d.t', ['2026-11'], client_factory=lambda: client).process([]))
    assert results == [{'months': ['2026-11'], 'rows_written': 0}]
    assert 'DELETE FROM `p.d.t`' in client.queries[1] and 'INSERT' not in client.queries[1]
