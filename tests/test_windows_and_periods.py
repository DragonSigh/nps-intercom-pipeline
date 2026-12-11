"""Окна выгрузки и выбор месяцев: Intercom отдаёт не больше 90 дней за одну выгрузку, диапазон режется на окна."""
import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nps_intercom import (  # noqa: E402
    EXPORT_WINDOW_DAYS, calculate_period_dates, period_selection, split_into_windows, whole_months,
)


def days(window):
    start, end = (date.fromisoformat(d) for d in window)
    return (end - start).days


def test_single_month_is_one_window_unchanged():
    # штатный месячный запуск: одна выгрузка, как и до исправления
    assert split_into_windows('2026-11-01', '2026-12-01') == [('2026-11-01', '2026-12-01')]


def test_range_is_tiled_by_windows_of_at_most_90_days():
    windows = split_into_windows('2025-06-01', '2025-12-01')
    assert windows == [('2025-06-01', '2025-08-30'), ('2025-08-30', '2025-11-28'), ('2025-11-28', '2025-12-01')]


def test_windows_match_the_reference_exports_on_disk():
    # окна, которыми выгружался предыдущий год для эталона
    assert split_into_windows('2024-12-01', '2025-11-01') == [
        ('2024-12-01', '2025-03-01'), ('2025-03-01', '2025-05-30'),
        ('2025-05-30', '2025-08-28'), ('2025-08-28', '2025-11-01'),
    ]


def test_windows_do_not_overlap_and_leave_no_gaps():
    windows = split_into_windows('2024-06-15', '2026-12-01')
    assert windows[0][0] == '2024-06-15' and windows[-1][1] == '2026-12-01'
    for (_, end), (start, _) in zip(windows, windows[1:]):
        assert end == start


def test_every_window_fits_the_intercom_limit():
    for window in split_into_windows('2020-01-01', '2026-12-01'):
        assert days(window) <= EXPORT_WINDOW_DAYS


def test_reversed_or_empty_range_is_rejected():
    with pytest.raises(ValueError):
        split_into_windows('2026-12-01', '2026-11-01')
    with pytest.raises(ValueError):
        split_into_windows('2026-11-01', '2026-11-01')


def test_whole_months_of_a_range():
    assert whole_months('2026-11-01', '2026-12-01') == ['2026-11']
    assert whole_months('2025-06-01', '2026-12-01') == ['2025-06', '2025-07', '2025-08', '2025-09', '2025-10', '2025-11',
                                                        '2025-12', '2026-01', '2026-02', '2026-03', '2026-04', '2026-05',
                                                        '2026-06', '2026-07', '2026-08', '2026-09', '2026-10', '2026-11']
    # месяц, срезанный границей диапазона, не отчётный
    assert whole_months('2025-06-15', '2026-12-01') == whole_months('2025-07-01', '2026-12-01')
    assert whole_months('2025-06-01', '2026-12-15') == whole_months('2025-06-01', '2026-12-01')
    assert whole_months('2026-11-01', '2026-11-20') == []


def test_regular_job_reports_one_period_back():
    start, end = calculate_period_dates('monthly', 1)
    run_period, months = period_selection(start, end, date_range=False, debug_mode=False)
    assert (run_period, months) == (start[:7], None)
    assert period_selection('2026-01-01', '2026-04-01', False, False, period_type='quarterly') == ('2026-Q1', None)


def test_date_range_reports_every_whole_month_without_debug():
    run_period, months = period_selection('2025-06-01', '2026-12-01', date_range=True, debug_mode=False)
    assert run_period is None and len(months) == 18 and months[0] == '2025-06' and months[-1] == '2026-11'


def test_date_range_with_partial_edge_months_skips_them():
    _, months = period_selection('2025-06-15', '2026-12-15', date_range=True, debug_mode=False)
    assert months[0] == '2025-07' and months[-1] == '2026-11' and len(months) == 17


def test_date_range_without_a_whole_month_is_rejected():
    with pytest.raises(ValueError):
        period_selection('2026-11-01', '2026-11-20', date_range=True, debug_mode=False)


def test_debug_mode_has_no_period_filter():
    assert period_selection('2026-11-01', '2026-12-01', False, True) == (None, None)
    assert period_selection('2026-11-01', '2026-12-01', True, True) == (None, None)
