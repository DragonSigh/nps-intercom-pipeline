"""Сквозная логика пайплайна без Beam и Intercom: строки выгрузки → ответы → расчёт NPS → строки для BigQuery."""
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nps_intercom import CalculateNPS, NPS_SURVEYS, format_reviews, group_by_country, nps_rows, survey_answers  # noqa: E402

from test_survey_answers import row  # noqa: E402

Q = {lang: config['nps_question'] for lang, config in NPS_SURVEYS.items()}


def run_logic(rows, period_type='monthly', run_period=None, months=None):
    """То же, что делает граф в run(): FetchIntercomData (без Intercom) → CalculateNPS → строки BigQuery."""
    out = []
    for region, results in group_by_country(survey_answers(rows)).items():
        for payload in CalculateNPS(period_type, run_period, months).process({'region': region, 'results': results}):
            out.append(payload._asdict())
    return sorted(out, key=lambda r: (r['month'], r['country']))


def export_rows():
    return [
        # ноябрь 2026: русский 9, 4; английский 10; японский без ответа
        row('n1', Q['RU'], '9', received_at='2026-11-03T10:23:45.000Z'),
        row('n2', Q['RU'] + ' (2)', '4', received_at='2026-11-20T10:23:45.000Z'),
        row('n3', Q['ENG'], '10', received_at='2026-11-21T10:23:45.000Z'),
        row('n4', None, '', received_at='2026-11-22T10:23:45.000Z'),
        # октябрь 2026: русский 7; декабрь 2026: японский 0
        row('o1', Q['RU'], '7', received_at='2026-10-30T10:23:45.000Z', completed_at='2026-11-02T10:00:00.000Z'),
        row('d1', Q['JP'], '0', received_at='2026-12-01T00:30:00.000Z'),
        # прочие файлы выгрузки: у них нет колонок вопроса, но есть типовые колонки с оценкой и дата
        {'receipt_id': 'x1', 'answered_at': '2026-11-03T10:23:45.000Z', 'question': Q['RU'], 'response': '9'},
        {'user_id': 'u', 'receipt_id': 'x2', 'received_at': '2026-11-03T10:23:45.000Z', 'rating': '10'},
        {'receipt_id': 'x3', 'created_at': '2026-11-05T00:00:00.000Z', 'score': '8'},
        {'receipt_id': 'x4', 'answer': '5'},
    ]


def test_regular_monthly_job_counts_one_month_and_all_versions():
    rows = run_logic(export_rows(), run_period='2026-11')
    assert rows == [
        {'month': '2026-11', 'country': 'RU', 'total': 2, 'promoters': 1, 'neutral': 0, 'detractors': 1},
        {'month': '2026-11', 'country': 'US', 'total': 1, 'promoters': 1, 'neutral': 0, 'detractors': 0},
    ]


def test_date_range_job_counts_every_whole_month():
    rows = run_logic(export_rows(), months=['2026-10', '2026-11'])
    assert [(r['month'], r['country'], r['total']) for r in rows] == [('2026-10', 'RU', 1), ('2026-11', 'RU', 2), ('2026-11', 'US', 1)]


def test_rows_of_other_files_are_not_counted_even_in_debug_mode():
    # отладочный режим без фильтра периода: посторонние 4 строки не должны дать ни одной оценки
    debug = run_logic(export_rows())
    assert sum(r['total'] for r in debug) == 5
    assert {r['month'] for r in debug} == {'2026-10', '2026-11', '2026-12'}
    by_month = {(r['month'], r['country']): (r['total'], r['promoters'], r['neutral'], r['detractors']) for r in debug}
    assert by_month[('2026-10', 'RU')] == (1, 0, 1, 0)
    assert by_month[('2026-12', 'JP')] == (1, 0, 0, 1)


def test_chat_replies_never_enter_nps():
    results = [{'country': 'RU', 'date': datetime(2026, 11, 5), 'score': 10, 'source': 'chat'},
               {'country': 'RU', 'date': datetime(2026, 11, 5), 'score': 9, 'source': 'survey'}]
    assert nps_rows(results) == [
        {'month': '2026-11', 'country': 'RU', 'total': 1, 'promoters': 1, 'neutral': 0, 'detractors': 0}
    ]


def test_answers_without_date_are_dropped():
    results = [{'country': 'RU', 'date': None, 'score': 9},
               {'country': 'RU', 'date': datetime(2026, 11, 5), 'score': 6}]
    assert nps_rows(results, run_period='2026-11') == [
        {'month': '2026-11', 'country': 'RU', 'total': 1, 'promoters': 0, 'neutral': 0, 'detractors': 1}
    ]


def reviews_of(results):
    return [review._asdict() for review in format_reviews(results)]


def test_review_sheet_gets_only_rows_with_text():
    bare_answer = {'user_uuid': 'u1', 'country': 'RU', 'date': datetime(2026, 11, 5), 'score': 9, 'review': None, 'source': 'survey'}
    blank_reply = {'user_uuid': 'u2', 'country': 'RU', 'date': datetime(2026, 11, 6), 'score': 10, 'review': '   ', 'source': 'chat'}
    text_reply = {'user_uuid': 'u3', 'user_name': 'n', 'country': 'RU', 'date': datetime(2026, 11, 7), 'score': 10,
                  'review': 'Отличный браслет', 'category': 'promoter', 'source': 'chat'}
    rows = reviews_of([bare_answer, blank_reply, text_reply])
    assert len(rows) == 1
    assert rows[0]['user_uuid'] == 'u3' and rows[0]['review'] == 'Отличный браслет' and rows[0]['score'] == 10
    assert (rows[0]['date'], rows[0]['quarter'], rows[0]['country']) == ('2026-11-07', '2026 Q4', 'RU')
    assert reviews_of([bare_answer]) == []
    # a text without a score still goes to the sheet, with score 0
    assert reviews_of([dict(text_reply, score=None)])[0]['score'] == 0


def test_survey_answers_never_reach_the_review_sheet():
    rows = run_logic(export_rows())
    assert sum(r['total'] for r in rows) == 5          # all five answers are in the BigQuery rows ...
    answers = survey_answers(export_rows())
    assert reviews_of(answers) == []                   # ... and none of them is a review row


def test_calculate_nps_yields_only_nps_rows():
    results = survey_answers(export_rows())
    outputs = list(CalculateNPS().process({'region': 'RU', 'results': [r for r in results if r['country'] == 'RU']}))
    assert [type(o).__name__ for o in outputs] == ['Row'] * len(outputs)
    assert sorted(o.month for o in outputs) == ['2026-10', '2026-11']
