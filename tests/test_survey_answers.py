"""Разбор строк выгрузки: ответ — строка с оценкой NPS-вопроса, месяц — по received_at, дубликаты схлопываются."""
import csv
import io
import sys
import zipfile
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nps_intercom import (  # noqa: E402
    NPS_SURVEYS, has_nps_question_columns, oneoff_receipt_ids, rows_from_archive, rows_from_csv, survey_answers,
    survey_questions,
)

Q = {lang: config['nps_question'] for lang, config in NPS_SURVEYS.items()}
Q_ONEOFF = {lang: config['oneoff_question'] for lang, config in NPS_SURVEYS.items()}
COUNTRY = {lang: config['country_code'] for lang, config in NPS_SURVEYS.items()}


def row(receipt_id, question, answer, received_at='2026-11-03T10:23:45.123Z', **extra):
    """Строка answer_combined: служебные колонки и по одной колонке на каждую версию вопроса трёх языков."""
    base = {'receipt_id': receipt_id, 'user_id': f'user-{receipt_id}', 'user_external_id': '', 'name': '', 'email': '',
            'received_at': received_at, 'completed_at': ''}
    for config in NPS_SURVEYS.values():
        for question_text in survey_questions(config):
            base[question_text] = ''
            base[question_text + ' (2)'] = ''
    if question:
        base[question] = answer
    base.update(extra)
    return base


def test_answer_is_taken_from_any_version_of_the_question():
    ru = Q['RU']
    rows = [row('r1', ru + ' (2)', '9'), row('r2', ru + ' (6)', '4'), row('r3', ru, '10')]
    answers = survey_answers(rows)
    assert [(a['country'], a['score']) for a in answers] == [('RU', 9), ('RU', 4), ('RU', 10)]
    assert all(a['source'] == 'survey' for a in answers)


def test_every_language_goes_to_its_own_country():
    rows = [row('r1', Q['RU'], '9'), row('r2', Q['ENG'] + ' (2)', '3'), row('r3', Q['JP'], '7')]
    assert sorted(a['country'] for a in survey_answers(rows)) == ['JP', 'RU', 'US']


def test_row_without_answer_is_not_an_answer():
    assert survey_answers([row('r1', None, ''), row('r1', Q['RU'], 'NaN')]) == []


def test_month_is_taken_from_received_at_and_not_from_answer_time():
    # опрос отправлен 30 ноября, отвечен в декабре: ответ относится к ноябрю
    answers = survey_answers([row('r1', Q['RU'], '9', received_at='2026-11-30T23:30:00.000Z',
                                  completed_at='2026-12-02T10:00:00.000Z')])
    assert answers[0]['date'] == datetime(2026, 11, 30, 23, 30)


def test_received_at_with_offset_is_converted_to_utc():
    answers = survey_answers([row('r1', Q['RU'], '9', received_at='2026-12-01T02:00:00+03:00')])
    assert answers[0]['date'] == datetime(2026, 11, 30, 23, 0)


def test_row_without_received_at_is_skipped_and_not_dated_now():
    rows = [row('r1', Q['RU'], '9', received_at=''), row('r2', Q['RU'], '8', received_at='not a date'),
            row('r3', Q['RU'], '7', received_at=None)]
    rows[2].pop('received_at')  # колонки нет вовсе
    rows.append(row('r4', Q['RU'], '6'))
    answers = survey_answers(rows)
    assert len(answers) == 1 and answers[0]['score'] == 6


def test_the_same_receipt_in_two_windows_is_counted_once():
    first_window = [row('r1', Q['RU'], '9'), row('r2', Q['RU'], '8')]
    second_window = [row('r1', Q['RU'], '9'), row('r3', Q['RU'], '7')]
    assert sorted(a['score'] for a in survey_answers(first_window + second_window)) == [7, 8, 9]


def csv_bytes(header, *records):
    """CSV с корректным экранированием: в тексте вопроса есть запятые."""
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(header)
    writer.writerows(records)
    return out.getvalue().encode()


def test_only_files_with_nps_question_columns_are_read():
    combined = csv_bytes(['receipt_id', 'received_at', Q['RU']], ['r1', '2026-11-03T10:23:45.000Z', '9'])
    long_format = csv_bytes(['receipt_id', 'answered_at', 'question_id', 'question', 'response_type', 'response'],
                            ['r1', '2026-11-03T10:23:45.000Z', 'q1', Q['RU'], 'rating_scale', '9'])
    assert has_nps_question_columns(['receipt_id', Q['RU']]) is True
    assert has_nps_question_columns(['receipt_id', 'question', 'response']) is False
    assert len(rows_from_csv(combined)) == 1
    assert rows_from_csv(long_format) == []
    assert rows_from_csv(b'') == []


def test_archive_keeps_only_rows_that_can_hold_an_answer():
    buffer = io.BytesIO()
    combined = csv_bytes(['receipt_id', 'received_at', Q['RU'], Q['ENG']],
                         ['r1', '2026-11-03T10:23:45.000Z', '9', ''],
                         ['r2', '2026-11-04T10:23:45.000Z', '', '3'])
    long_format = csv_bytes(['receipt_id', 'answered_at', 'question', 'response'],
                            ['r1', '2026-11-03T10:23:45.000Z', Q['RU'], '9'])
    with zipfile.ZipFile(buffer, 'w') as zf:
        zf.writestr('csv/receipt_20261211-152055.csv',
                    'receipt_id,received_at,content_title,series_title\nr1,2026-11-03T10:23:45.000Z,NPS_JP,\n')
        zf.writestr('csv/answer_20261211-152008.csv', long_format)
        zf.writestr('csv/answer_combined_20261211-152011.csv', combined)
    rows, receipts = rows_from_archive(buffer.getvalue())
    assert len(rows) == 2 and receipts.found and receipts.oneoff == {'r1'}
    assert [(a['country'], a['score']) for a in survey_answers(rows)] == [('US', 3), ('RU', 9)]
