"""Разовые опросы NPS_ENG / NPS_RU / NPS_JP: ответ по их тексту считается только для рецепта с этим заголовком."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nps_intercom import NPS_SURVEYS, has_nps_question_columns, oneoff_receipt_ids, survey_answers  # noqa: E402

from test_survey_answers import Q, Q_ONEOFF, row  # noqa: E402


def receipt_csv(*records):
    """receipt_*.csv of the export; records are (receipt_id, content_title, series_title, first_answer)."""
    header = "receipt_id,content_title,series_title,first_answer\n"
    return (header + "".join(",".join(record) + "\n" for record in records)).encode()


def test_oneoff_answer_counts_only_for_a_receipt_with_the_survey_title():
    answers = [row('r1', Q_ONEOFF['RU'], '9'), row('r2', Q_ONEOFF['RU'], '4'), row('r3', Q_ONEOFF['JP'], '7')]
    # без файла рецептов ответы разовых опросов не считаются
    assert survey_answers(answers) == []
    # r2 — другой опрос с тем же текстом (например NPS_EarlyBirds_JP), r3 — разовый опрос другого языка
    named = {'r1', 'r3'}
    assert [(a['country'], a['score']) for a in survey_answers(answers, named)] == [('RU', 9), ('JP', 7)]


def test_series_answers_need_no_receipt_proof():
    answers = [row('r1', Q['RU'] + ' (2)', '9'), row('r2', Q['ENG'], '3')]
    assert sorted(a['score'] for a in survey_answers(answers)) == [3, 9]


def test_a_series_answer_wins_over_an_oneoff_cell_in_the_same_row():
    answers = [row('r1', Q['RU'], '9', **{Q_ONEOFF['RU']: '1'})]
    assert [(a['country'], a['score']) for a in survey_answers(answers)] == [('RU', 9)]


def test_oneoff_receipt_ids_come_from_the_receipt_file_only():
    titles = {config['oneoff_title'] for config in NPS_SURVEYS.values()}
    assert titles == {'NPS_ENG', 'NPS_RU', 'NPS_JP'}
    content = receipt_csv(('r1', 'NPS_RU', '', ''), ('r2', 'NPS_EarlyBirds_JP', '', ''),
                          ('r3', 'NPS_JP', '', ''), ('r4', 'Thank promoters RU (Q1)', 'Measure NPS® and follow-up_RU', ''))
    assert oneoff_receipt_ids(content) == {'r1', 'r3'}
    assert oneoff_receipt_ids(b'receipt_id,received_at\nr1,2025-03-05T10:00:00.000Z\n') == set()
    assert oneoff_receipt_ids(b'') == set()


def test_export_with_oneoff_columns_only_is_recognised():
    assert has_nps_question_columns(['receipt_id', Q_ONEOFF['RU']]) is True
    assert has_nps_question_columns(['receipt_id', Q_ONEOFF['JP'] + ' (2)', Q_ONEOFF['ENG']]) is True
