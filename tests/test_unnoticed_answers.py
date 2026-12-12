"""Контроль будущих версий опроса: ответы, которые не ловятся известными текстами вопросов, видны в логе."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nps_intercom import (  # noqa: E402
    NPS_SURVEYS, ReceiptIndex, is_question_column, looks_like_score, receipt_index_from_csv,
    survey_answers, unnoticed_answers,
)

from test_survey_answers import Q, Q_ONEOFF, row  # noqa: E402

SERIES = {lang: config['series_name'] for lang, config in NPS_SURVEYS.items()}
NEW_TEXT = 'Спасибо! Насколько вероятно, что вы порекомендуете HEALBE?'


def receipts_csv(*records):
    """records: (receipt_id, content_title, series_title, first_answer[, conversation_id])."""
    out = ["receipt_id,content_title,series_title,first_answer,conversation_id"]
    for record in records:
        out.append(",".join(list(record) + [""] * (5 - len(record))))
    return ("\n".join(out) + "\n").encode()


def ru_survey(receipt_id, answered, series_title=None):
    return (receipt_id, 'Q1 NPS Survey RU', series_title or SERIES['RU'], '2026-11-05T10:00:00.000Z' if answered else '')


def ru_answer(receipt_id, score):
    return row(receipt_id, Q['RU'], score)


def test_no_receipt_file_no_check():
    answers = [ru_answer('r1', '9')]
    assert unnoticed_answers([ru_answer('r1', '9')], answers, ReceiptIndex()) == []
    assert unnoticed_answers([ru_answer('r1', '9')], answers, None) == []
    assert unnoticed_answers([ru_answer('r1', '9')], answers, {'r1'}) == []


def test_everything_covered_gives_no_problem():
    receipts = receipt_index_from_csv(receipts_csv(ru_survey('r1', True), ru_survey('r2', True), ru_survey('r3', False)))
    data = [ru_answer('r1', '9'), ru_answer('r2', '4')]
    assert unnoticed_answers(data, survey_answers(data, receipts), receipts) == []


def test_reissued_question_text_is_reported_with_its_column():
    receipts = receipt_index_from_csv(receipts_csv(ru_survey('r1', True)))
    data = [row('r1', None, '', **{NEW_TEXT: '9', 'company_id': '5'})]
    problems = unnoticed_answers(data, survey_answers(data, receipts), receipts)
    assert len(problems) == 1
    problem = problems[0]
    assert problem['language'] == 'RU' and problem['country'] == 'RU'
    assert problem['survey_receipts_answered'] == 1 and problem['answers_counted'] == 0 and problem['answers_missing'] == 1
    assert problem['suspicious_columns'] == {NEW_TEXT: 1}   # company_id is a service column: not reported
    assert survey_answers(data, receipts) == []              # and nothing is counted — hence the warning


def test_missing_answers_beyond_tolerance_are_reported():
    receipts = receipt_index_from_csv(receipts_csv(*[ru_survey(f'r{i}', True) for i in range(5)]))
    data = [ru_answer('r0', '9'), ru_answer('r1', '9')]      # three answered receipts have no counted answer
    problems = unnoticed_answers(data, survey_answers(data, receipts), receipts)
    assert [(p['survey_receipts_answered'], p['answers_missing'], p['suspicious_columns']) for p in problems] == [(5, 3, {})]


def test_small_shortfall_stays_silent():
    receipts = receipt_index_from_csv(receipts_csv(*[ru_survey(f'r{i}', True) for i in range(4)]))
    data = [ru_answer('r0', '9'), ru_answer('r1', '9'), ru_answer('r2', '9')]
    assert unnoticed_answers(data, survey_answers(data, receipts), receipts) == []


def test_looks_like_score():
    assert looks_like_score('9') and looks_like_score(' 10 - Точно порекомендую') and looks_like_score('0, 0')
    assert not looks_like_score('2026-11-03T10:23:45.000Z')
    assert not looks_like_score('63f1a2b4c5d6e7f8a9b0c1d2')
    assert not looks_like_score('abc') and not looks_like_score('') and not looks_like_score(None) and not looks_like_score('11')


def test_is_question_column():
    assert is_question_column(Q['RU']) and is_question_column(Q['RU'] + ' (4)') and is_question_column(Q_ONEOFF['ENG'])
    assert not is_question_column(NEW_TEXT) and not is_question_column(Q['RU'] + 'x')


def test_receipt_index_reads_surveys_oneoffs_and_branches():
    content = receipts_csv(
        ru_survey('s1', True), ('s2', ' Q3 NPS Survey ', SERIES['ENG'], ''), ('s3', 'Q2 NPS Survey', SERIES['ENG'], ''),
        ('s4', 'Q4 NPS Survey JP ', SERIES['JP'], '2026-11-06T10:00:00.000Z'),
        ('o1', 'NPS_JP', '', ''), ('b1', 'Thank promoters RU (Q1)', SERIES['RU'], '', '215476702788864'),
        ('b2', 'Understand critics', SERIES['ENG'], '', ''), ('x1', 'Some other email', 'Other series', '', ''),
    )
    index = receipt_index_from_csv(content)
    assert index.found
    assert set(index.surveys['RU']) == {'s1'} and set(index.surveys['ENG']) == {'s2', 's3'}
    assert set(index.surveys['JP']) == {'s4', 'o1'} and index.oneoff == {'o1'}
    assert index.surveys['JP']['s4']['answered'] is True      # a title with a trailing space is still the survey
    assert index.surveys['RU']['s1']['answered'] is True and index.surveys['ENG']['s2']['answered'] is False
    assert [(b['kind'], b['language'], b['conversation_id'], b['country']) for b in index.branches] == [
        ('promoter', 'RU', '215476702788864', 'RU'), ('detractor', 'ENG', None, 'US')]
    merged = ReceiptIndex().merge(index).merge(receipt_index_from_csv(b'receipt_id\n'))
    assert merged.found and len(merged.branches) == 2
    assert receipt_index_from_csv(b'receipt_id,received_at\nr1,x\n').found is False


def test_a_counted_row_with_a_numeric_free_text_is_not_suspicious():
    feedback = 'Если Вам есть чем поделиться о своем опыте использования GoBe, мы будем рады обратной связи!'
    receipts = receipt_index_from_csv(receipts_csv(ru_survey('r1', True)))
    data = [row('r1', Q['RU'], '9', **{feedback: '7'})]     # a person typed a bare number into the text field
    assert unnoticed_answers(data, survey_answers(data, receipts), receipts) == []
