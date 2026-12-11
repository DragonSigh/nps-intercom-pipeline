"""Оценка NPS из строки выгрузки Intercom: считать ответы всех версий опроса и только их."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nps_intercom import NPS_SURVEYS, extract_score, nps_question_columns  # noqa: E402

QUESTION = NPS_SURVEYS['RU']['nps_question']
Q2, Q6 = QUESTION + ' (2)', QUESTION + ' (6)'


def test_all_versions_of_the_question_are_found():
    row = {QUESTION: '', Q2: '9', Q6: '', 'receipt_id': '1'}
    assert nps_question_columns(row, QUESTION) == [QUESTION, Q2, Q6]


def test_answer_in_suffixed_version_is_counted():
    # ответ пришёл в третьей версии опроса: до исправления такая строка не считалась
    assert extract_score({QUESTION: '', Q2: '', Q6: '4'}, QUESTION) == 4
    assert extract_score({Q2: '10'}, QUESTION) == 10


def test_answer_in_exact_version_is_counted():
    assert extract_score({QUESTION: '7'}, QUESTION) == 7


def test_row_without_answer_has_no_score():
    assert extract_score({QUESTION: '', Q2: '', Q6: None}, QUESTION) is None


def test_unrelated_columns_are_not_used_when_question_columns_exist():
    # в строке есть колонки вопроса и посторонняя колонка response: оценку берём только из вопроса
    assert extract_score({'response': '5', QUESTION: '', Q2: ''}, QUESTION) is None


def test_rows_of_other_export_files_never_score():
    # длинный формат answer_*.csv: ответ лежит в response, а текст вопроса — в колонке question
    answer_row = {'receipt_id': '1', 'answered_at': '2026-11-03T10:23:45.000Z', 'question_id': 'q',
                  'question': QUESTION, 'response_type': 'rating_scale', 'response': '9'}
    assert extract_score(answer_row, QUESTION) is None
    # прочие файлы выгрузки с типовыми колонками answer / rating / score / response
    assert extract_score({'receipt_id': '2', 'rating': '9'}, QUESTION) is None
    assert extract_score({'receipt_id': '3', 'answer': '8', 'response': '7', 'score': '6'}, QUESTION) is None
    # без текста вопроса оценка не ищется вовсе
    assert extract_score({'response': '8'}) is None
    assert nps_question_columns({'response': '8'}, None) == []
    assert nps_question_columns({'response': '8'}, '') == []


def test_score_must_be_between_0_and_10():
    assert extract_score({QUESTION: '0'}, QUESTION) == 0
    assert extract_score({QUESTION: '10'}, QUESTION) == 10
    assert extract_score({QUESTION: '11'}, QUESTION) is None
    assert extract_score({QUESTION: '-1'}, QUESTION) is None
    assert extract_score({QUESTION: 'abc'}, QUESTION) is None
    assert extract_score({QUESTION: 'NaN'}, QUESTION) is None


def test_labelled_answer_gives_its_leading_number():
    assert extract_score({QUESTION: '10 - Точно порекомендую'}, QUESTION) == 10
    assert extract_score({QUESTION: '0, 0'}, QUESTION) == 0
    assert extract_score({QUESTION: ' 7 '}, QUESTION) == 7


def test_several_question_texts_are_all_searched():
    other = NPS_SURVEYS['ENG']['nps_question']
    row = {other: '', other + ' (2)': '8', QUESTION: ''}
    assert extract_score(row, [QUESTION, other]) == 8
    assert nps_question_columns(row, [QUESTION, other]) == [QUESTION, other, other + ' (2)']
