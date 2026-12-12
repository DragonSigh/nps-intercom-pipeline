"""Свободные ответы: реплики пользователя в диалогах веток серии и тексты в самих разовых опросах."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from google.oauth2 import service_account as sa_module

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import nps_intercom  # noqa: E402
from nps_intercom import (  # noqa: E402
    NPS_SURVEYS, ReplaceReviews, collect_reviews, conversation_replies, create_reviews_table_script, html_to_text, in_review_sheet,
    latest_survey_before, receipt_index_from_csv, replace_reviews_script, review_records, reply_events_from_csv,
    starter_branch,
    survey_text_answers, sql_literal, utc_datetime,
)

from test_survey_answers import Q_ONEOFF, row  # noqa: E402

SERIES = {lang: config['series_name'] for lang, config in NPS_SURVEYS.items()}
TEXT = {lang: config['oneoff_text_question'] for lang, config in NPS_SURVEYS.items()}
STARTERS = {'promoter': 'Спасибо за высокую оценку!', 'neutral': 'Нам важно стать лучше', 'detractor': 'мы видим, что вы оценили'}


def receipts_csv(*records):
    """records: dicts with receipt_id, content_title, series_title, user_id and optional extras."""
    columns = ['receipt_id', 'user_id', 'user_external_id', 'name', 'email', 'content_title', 'series_title',
               'conversation_id', 'received_at', 'first_answer', 'first_reply']
    lines = [','.join(columns)]
    for record in records:
        lines.append(','.join(str(record.get(c, '')) for c in columns))
    return ('\n'.join(lines) + '\n').encode()


def survey(receipt_id, user='u1', sent='2026-11-01T10:00:00.000Z', answered=False, lang='RU'):
    return {'receipt_id': receipt_id, 'user_id': user, 'user_external_id': f'ext-{user}', 'name': 'Ann', 'email': 'a@example.com',
            'content_title': 'Q1 NPS Survey RU' if lang == 'RU' else 'Q2 NPS Survey', 'series_title': SERIES[lang],
            'received_at': sent, 'first_answer': '2026-11-01T10:01:00.000Z' if answered else ''}


def branch(receipt_id, conversation_id, kind='promoter', replied=True, user='u1', sent='2026-11-01T10:05:00.000Z'):
    title = {'promoter': 'Thank promoters RU (Q1)', 'neutral': 'Understand passives RU', 'detractor': 'Understand critics RU'}[kind]
    return {'receipt_id': receipt_id, 'user_id': user, 'user_external_id': f'ext-{user}', 'name': 'Ann', 'email': 'a@example.com',
            'content_title': title, 'series_title': SERIES['RU'], 'conversation_id': conversation_id, 'received_at': sent,
            'first_reply': '2026-11-01T10:10:00.000Z' if replied else ''}


def part(kind, author_type, body, created_at, author_id='u1', name='Ann', email='a@example.com'):
    return {'type': 'conversation_part', 'part_type': kind, 'body': body, 'created_at': created_at,
            'author': {'type': author_type, 'id': author_id, 'name': name, 'email': email}}


def epoch(text):
    return int(datetime.strptime(text, '%Y-%m-%dT%H:%M:%S').replace(tzinfo=timezone.utc).timestamp())


def conversation(conversation_id, starter, parts):
    return {'type': 'conversation', 'id': conversation_id, 'created_at': epoch('2026-11-01T10:10:00'),
            'source': {'type': 'conversation', 'delivered_as': 'automated', 'body': starter,
                       'author': {'type': 'admin', 'id': 'admin1'}},
            'contacts': {'type': 'contact.list', 'contacts': [{'type': 'contact', 'id': 'u1', 'external_id': None}]},
            'conversation_parts': {'type': 'conversation_part.list', 'conversation_parts': parts}}


class FakeClient:
    def __init__(self):
        self.queries = []

    def query(self, sql):
        self.queries.append(sql)
        return type('Job', (), {'result': lambda self: None})()


class FakeService:
    def __init__(self, conversations):
        self.conversations, self.asked = conversations, []

    def get_conversation(self, conversation_id):
        self.asked.append(conversation_id)
        return self.conversations.get(conversation_id)


def test_html_to_text():
    assert html_to_text('<p>Спасибо! &amp; всего доброго<br>вторая строка</p><p>Ann &quot;A&quot;</p>') == (
        'Спасибо! & всего доброго\nвторая строка\nAnn "A"')
    assert html_to_text('') == '' and html_to_text(None) == ''


def test_utc_datetime():
    assert utc_datetime(epoch('2026-11-01T10:10:00')) == datetime(2026, 11, 1, 10, 10)
    assert utc_datetime(None) is None and utc_datetime('not a time') is None


def test_conversation_replies_are_the_users_comments_only():
    conv = conversation('c1', '<p>стартовое сообщение</p>', [
        part('comment', 'user', '<p>Отлично!</p>', epoch('2026-11-01T10:10:00')),
        part('comment', 'admin', '<p>Спасибо за ответ</p>', epoch('2026-11-01T10:12:00'), author_id='admin1', name='Bot'),
        part('conversation_attribute_updated_by_admin', 'bot', 'open', epoch('2026-11-01T10:12:05')),
        part('comment', 'user', '<p></p>', epoch('2026-11-01T10:13:00')),        # an empty comment is not a reply
        part('comment', 'user', 'Благодарю', epoch('2026-11-01T10:20:00')),
    ])
    replies = conversation_replies(conv)
    assert [(when, text) for when, _, text in replies] == [
        (datetime(2026, 11, 1, 10, 10), 'Отлично!'), (datetime(2026, 11, 1, 10, 20), 'Благодарю')]
    assert replies[0][1]['id'] == 'u1' and replies[0][1]['email'] == 'a@example.com'


def test_starter_branch_is_read_from_the_first_message():
    assert starter_branch(conversation('c', '<p>Спасибо за высокую оценку! Ответьте на вопрос.</p>', [])) == ('RU', 'promoter')
    assert starter_branch(conversation('c', '<p>we noticed that your experience was not perfect</p>', [])) == ('ENG', 'detractor')
    assert starter_branch(conversation('c', '<p>Добрый день!</p>', [])) == (None, None)


def test_latest_survey_before_follows_user_and_time():
    receipts = receipt_index_from_csv(receipts_csv(
        survey('s1', sent='2026-10-05T10:00:00.000Z'), survey('s2', sent='2026-11-01T10:00:00.000Z'),
        survey('x1', user='u2', sent='2026-11-09T10:00:00.000Z')))
    moment = datetime(2026, 11, 10)
    assert latest_survey_before(receipts, 'RU', 'u1', moment)['receipt_id'] == 's2'
    assert latest_survey_before(receipts, 'RU', 'u1', datetime(2026, 10, 20))['receipt_id'] == 's1'
    assert latest_survey_before(receipts, 'RU', 'u1', datetime(2026, 9, 1)) is None
    assert latest_survey_before(receipts, 'RU', 'nobody', moment) is None
    # the language of the chat has no survey of the user: any language is accepted
    receipts.surveys['ENG']['e1'] = dict(survey('e1', sent='2026-10-01T10:00:00.000Z', lang='ENG'))
    assert latest_survey_before(receipts, 'ENG', 'u1', moment)['receipt_id'] == 'e1'


def test_review_records_take_score_and_survey_time_from_the_matched_survey():
    receipts = receipt_index_from_csv(receipts_csv(survey('s1', answered=True), branch('b1', 'c1')))
    conv = conversation('c1', '<p>Спасибо за высокую оценку!</p>', [part('comment', 'user', '<p>Отлично!</p>', epoch('2026-11-01T10:10:00'))])
    records = review_records(conv, receipts.branches[0], receipts, {'s1': 9})
    assert len(records) == 1 and records[0] == {
        'conversation_id': 'c1', 'receipt_id': 'b1', 'user_uuid': 'u1', 'user_external_id': 'ext-u1', 'user_name': 'Ann',
        'user_email': 'a@example.com', 'country': 'RU', 'survey_received_at': datetime(2026, 11, 1, 10, 0),
        'date': datetime(2026, 11, 1, 10, 10), 'score': 9, 'category': 'promoter', 'review': 'Отлично!', 'source': 'survey_chat'}
    # the branch kind is used when the first message is not recognised
    other = dict(conv, source=dict(conv['source'], body='<p>Здравствуйте!</p>'))
    assert review_records(other, receipts.branches[0], receipts, {'s1': 9})[0]['category'] == 'promoter'
    # no survey of this user before the reply: the score and the survey time are unknown, the text is kept
    no_surveys = receipt_index_from_csv(receipts_csv(branch('b1', 'c1')))
    record = review_records(conv, no_surveys.branches[0], no_surveys, {})[0]
    assert record['score'] is None and record['survey_received_at'] is None and record['review'] == 'Отлично!'


def test_survey_text_answers_need_a_named_oneoff_receipt():
    receipts = receipt_index_from_csv(receipts_csv(
        dict(survey('o1', lang='RU'), content_title='NPS_RU', series_title=''),
        dict(survey('o2', lang='RU'), content_title='NPS_RU', series_title='')))
    data = [row('o1', Q_ONEOFF['RU'], '9', **{TEXT['RU']: '<p>Отличный браслет</p>'}),
            row('o2', Q_ONEOFF['RU'], ''),                         # no text: not a review
            row('x1', Q_ONEOFF['RU'], '9', **{TEXT['RU']: 'чужой опрос'})]   # the receipt is not an NPS survey
    records = survey_text_answers(data, receipts)
    assert len(records) == 1 and records[0]['source'] == 'survey_text' and records[0]['review'] == 'Отличный браслет'
    assert records[0]['score'] == 9 and records[0]['category'] is None and records[0]['conversation_id'] is None
    assert records[0]['country'] == 'RU' and records[0]['receipt_id'] == 'o1' and records[0]['user_uuid'] == 'user-o1'
    assert records[0]['survey_received_at'] == datetime(2026, 11, 3, 10, 23, 45, 123000)   # from received_at of the row
    assert survey_text_answers(data, None) == []


def test_collect_reviews_fetches_every_replied_branch_once():
    receipts = receipt_index_from_csv(receipts_csv(branch('b1', 'c1'), branch('b2', 'c2', kind='detractor'),
                                                   branch('b3', 'c3', replied=False), branch('b4', 'c1', kind='promoter')))
    conv = conversation('c1', STARTERS['promoter'], [part('comment', 'user', 'Отлично!', epoch('2026-11-01T10:10:00'))])
    service = FakeService({'c1': conv})
    records = collect_reviews(service, [], receipts, [], pause=0)
    assert service.asked == ['c1', 'c2']           # c2 no longer exists, c3 has no reply, c1 is read once
    assert [(r['conversation_id'], r['review']) for r in records] == [('c1', 'Отлично!')]


def test_sql_literal():
    assert sql_literal(None) == 'NULL' and sql_literal(7) == '7' and sql_literal(True) == 'TRUE'
    assert sql_literal(datetime(2026, 11, 1, 10, 10)) == "TIMESTAMP '2026-11-01 10:10:00'"
    assert sql_literal(datetime(2026, 11, 1, 10, 10, 5, 123456)) == "TIMESTAMP '2026-11-01 10:10:05.123456'"
    assert sql_literal(datetime(2026, 11, 1, 13, 10, tzinfo=timezone(timedelta(hours=3)))) == "TIMESTAMP '2026-11-01 10:10:00'"
    assert sql_literal("it's a \\ test") == "'it\\'s a \\\\ test'"        # GoogleSQL escapes a quote with a backslash
    assert sql_literal("строка 1\nстрока 2\r\nконец") == "'строка 1\\nстрока 2\\r\\nконец'"   # a raw line break closes the literal
    assert sql_literal("a\tb") == "'a\\u0009b'" and sql_literal("x\x00y") == "'x\\u0000y'"
    with pytest.raises(ValueError):
        sql_literal([1, 2])


def test_replace_reviews_script_is_one_transaction_by_receipt():
    script = replace_reviews_script('p:d.t', [
        {'receipt_id': '11', 'conversation_id': 'c1', 'user_uuid': 'u1', 'user_external_id': None, 'user_name': 'Ann',
         'user_email': 'a@example.com', 'country': 'RU', 'survey_received_at': datetime(2026, 11, 1, 10),
         'date': datetime(2026, 11, 1, 10, 10), 'score': None, 'category': 'promoter', 'review': "Great 'work'", 'source': 'survey_chat'},
        {'receipt_id': '11', 'conversation_id': 'c1', 'user_uuid': 'u1', 'user_external_id': None, 'user_name': 'Ann',
         'user_email': 'a@example.com', 'country': 'RU', 'survey_received_at': datetime(2026, 11, 1, 10),
         'date': datetime(2026, 11, 1, 10, 20), 'score': 9, 'category': 'promoter', 'review': 'Thanks', 'source': 'survey_chat'},
    ])
    lines = script.split('\n')
    assert lines[0] == 'BEGIN TRANSACTION;' and lines[-1] == 'COMMIT;'
    assert lines[1] == "DELETE FROM `p.d.t` WHERE receipt_id IN ('11');"
    assert lines[2].startswith('INSERT INTO `p.d.t` (conversation_id, receipt_id, user_uuid, user_external_id, user_name, '
                               'user_email, country, survey_received_at, answered_at, score, followup_kind, review, source) VALUES')
    assert lines[3] == "('c1', '11', 'u1', NULL, 'Ann', 'a@example.com', 'RU', TIMESTAMP '2026-11-01 10:00:00', TIMESTAMP '2026-11-01 10:10:00', NULL, 'promoter', 'Great \\'work\\'', 'survey_chat'),"
    assert lines[4] == "('c1', '11', 'u1', NULL, 'Ann', 'a@example.com', 'RU', TIMESTAMP '2026-11-01 10:00:00', TIMESTAMP '2026-11-01 10:20:00', 9, 'promoter', 'Thanks', 'survey_chat');"
    with pytest.raises(ValueError):
        replace_reviews_script('p:d.t', [{'receipt_id': "11'); DROP TABLE x; --", 'review': 'x'}])


def test_reviews_table_script_and_dofn():
    assert create_reviews_table_script('p:d.t').startswith(
        'CREATE TABLE IF NOT EXISTS `p.d.t` (conversation_id STRING, receipt_id STRING, user_uuid STRING, '
        'user_external_id STRING, user_name STRING, user_email STRING, country STRING, survey_received_at TIMESTAMP, '
        'answered_at TIMESTAMP, score INT64, followup_kind STRING, review STRING, source STRING)')
    record = {'receipt_id': '11', 'conversation_id': 'c1', 'user_uuid': 'u1', 'user_external_id': None, 'user_name': 'Ann',
              'user_email': 'a@example.com', 'country': 'RU', 'survey_received_at': None, 'date': datetime(2026, 11, 1, 10, 10),
              'score': 9, 'category': 'promoter', 'review': 'Отлично!', 'source': 'survey_chat'}
    client = FakeClient()
    result = list(ReplaceReviews('p:d.t', client_factory=lambda: client).process([record, dict(record, review='  ')]))
    assert result == [{'rows_written': 1, 'by_source': {'survey_chat': 1}}]
    assert len(client.queries) == 2 and client.queries[0].startswith('CREATE TABLE IF NOT EXISTS') and client.queries[1].startswith('BEGIN TRANSACTION;')
    empty = FakeClient()
    assert list(ReplaceReviews('p:d.t', client_factory=lambda: empty).process([])) == [{'rows_written': 0}]
    assert empty.queries == []


def test_fetch_dofn_emits_answers_and_tagged_reviews(monkeypatch):
    receipts = receipt_index_from_csv(receipts_csv(survey('s1', answered=True), branch('b1', 'c1')))
    data = [row('s1', nps_intercom.NPS_SURVEYS['RU']['nps_question'], '9')]
    conv = conversation('c1', STARTERS['promoter'], [part('comment', 'user', 'Отлично!', epoch('2026-11-01T10:10:00'))])

    class Service(FakeService):
        def __init__(self, api_key):
            super().__init__({'c1': conv})

        def get_nps_data(self, start, end):
            return data, receipts

    monkeypatch.setattr(nps_intercom, 'IntercomService', Service)
    outputs = list(nps_intercom.FetchIntercomData('key', '2026-11-01', '2026-12-01', True).process(None))
    tagged = [o for o in outputs if isinstance(o, nps_intercom.beam.pvalue.TaggedOutput)]
    answers = [o for o in outputs if not isinstance(o, nps_intercom.beam.pvalue.TaggedOutput)]
    assert [(o.tag, o.value['review'], o.value['score']) for o in tagged] == [('reviews', 'Отлично!', 9)]
    assert [(o['region'], len(o['results'])) for o in answers] == [('RU', 1)]
    off = list(nps_intercom.FetchIntercomData('key', '2026-11-01', '2026-12-01', False).process(None))
    assert all(not isinstance(o, nps_intercom.beam.pvalue.TaggedOutput) for o in off) and len(off) == 1


def test_review_sheet_gets_only_the_latest_month_under_restatement():
    text = {'review': 'Отлично!', 'date': datetime(2026, 11, 7, 10)}
    assert in_review_sheet(text) is True and in_review_sheet(text, None) is True
    assert in_review_sheet(text, '2026-11') is True
    assert in_review_sheet(text, '2026-12') is False            # an older month is not appended again
    assert in_review_sheet(dict(text, review='  '), '2026-11') is False
    assert in_review_sheet(dict(text, date=None), '2026-11') is False


def test_sheet_writer_is_called_the_way_the_graph_calls_it(monkeypatch):
    written = []
    monkeypatch.setattr(nps_intercom, 'write_to_sheets',
                        lambda reviews, spreadsheet_id, credentials_path=None: written.append((spreadsheet_id, len(reviews))) or [{"updatedRows": len(reviews)}])
    record = {'receipt_id': '11', 'conversation_id': 'c1', 'user_uuid': 'u1', 'user_external_id': None, 'user_name': 'Ann',
              'user_email': 'a@example.com', 'country': 'RU', 'survey_received_at': None, 'date': datetime(2026, 11, 1, 10, 10),
              'score': 9, 'category': 'promoter', 'review': 'Отлично!', 'source': 'survey_chat'}
    # the graph passes the side input by the keyword reviews_as_list
    result = list(nps_intercom.WriteReviewsToSheets('sheet-1').process(None, reviews_as_list=[record]))
    assert result == [{'status': 'success', 'written_reviews': 1}] and written == [('sheet-1', 1)]
    assert list(nps_intercom.WriteReviewsToSheets('sheet-1').process(None, reviews_as_list=[])) == []


def test_reply_events_come_from_the_reply_file_and_mark_a_branch_replied():
    events = reply_events_from_csv(b"receipt_id,replied_at\n35271306425,2026-11-08T08:03:51.000Z\n,2026-11-08T08:03:51.000Z\n111,\n")
    assert events.reply_events == {'35271306425'} and events.found is False
    assert reply_events_from_csv(b'receipt_id,received_at\n1,x\n').reply_events == set()
    # the branch was sent in one export window and answered in the next: first_reply is empty, the event is there
    receipts = receipt_index_from_csv(receipts_csv(branch('b1', 'c1', replied=False), branch('b2', 'c2', replied=False)))
    assert collect_reviews(FakeService({}), [], receipts, [], pause=0) == []
    receipts.merge(reply_events_from_csv(b"receipt_id,replied_at\nb1,2026-11-08T08:03:51.000Z\n"))
    conv = conversation('c1', STARTERS['promoter'], [part('comment', 'user', 'Отлично!', epoch('2026-11-01T10:10:00'))])
    service = FakeService({'c1': conv})
    records = collect_reviews(service, [], receipts, [], pause=0)
    assert service.asked == ['c1'] and [r['review'] for r in records] == ['Отлично!']


class FakeSheets:
    """googleapiclient-like client: records the calls, answers from canned data."""

    def __init__(self, existing_sheets=('NPS Reviews',), header=None, column_a=None):
        self.calls = []
        self.existing = list(existing_sheets)
        self.canned = {'A1:F1': {'values': [header or list(nps_intercom.REVIEW_SHEET_COLUMNS)]},
                        'A:A': {'values': column_a or [['user_uuid'], ['u1'], ['u2']]}}
        self.rows = []

    def spreadsheets(self):
        return self

    def get(self, **kw):
        self.calls.append(('get', kw.get('range')))
        if 'range' not in kw:
            return SimpleNamespace(execute=lambda: {'sheets': [{'properties': {'title': t}} for t in self.existing]})
        key = kw['range'].split('!')[1]
        return SimpleNamespace(execute=lambda: self.canned[key])

    def values(self):
        return self

    def batchUpdate(self, **kw):
        self.calls.append(('batchUpdate', kw['body']['requests'][0]['addSheet']['properties']['gridProperties']))
        self.existing.append('NPS Reviews')
        return SimpleNamespace(execute=lambda: {})

    def update(self, **kw):
        self.calls.append(('update', kw['range'], kw['body']['values']))
        self.rows.extend(kw['body']['values'])
        return SimpleNamespace(execute=lambda: {'updatedRows': len(kw['body']['values'])})


def record(review='Отлично!', **extra):
    base = {'receipt_id': '11', 'conversation_id': 'c1', 'user_uuid': 'u1', 'user_external_id': None, 'user_name': 'Ann',
            'user_email': 'a@example.com', 'country': 'RU', 'survey_received_at': None, 'date': datetime(2026, 11, 1, 10, 10),
            'score': 9, 'category': 'promoter', 'review': review, 'source': 'survey_chat'}
    base.update(extra)
    return base


def test_review_sheet_keeps_the_layout_of_the_existing_sheet(monkeypatch):
    sheets = FakeSheets()
    monkeypatch.setattr(nps_intercom, 'sheets_credentials', lambda credentials_path=None: object())
    monkeypatch.setattr(nps_intercom, 'build', lambda *a, **k: sheets)
    assert nps_intercom.REVIEW_SHEET_COLUMNS == ['user_uuid', 'country', 'date', 'quarter', 'score', 'review']
    results = nps_intercom.write_to_sheets(nps_intercom.format_reviews([record("Всё 'хорошо'\nвторая строка")]), 'sheet-1')
    # 2 data rows + header in column A -> the write starts at row 4; six columns in the order of the sheet
    assert ('update', "NPS Reviews!A4", [['u1', 'RU', '2026-11-01', '2026 Q4', '9', "Всё 'хорошо'\nвторая строка"]]) in sheets.calls
    assert results[0]['updatedRows'] == 1
    assert not any(call[0] == 'batchUpdate' for call in sheets.calls)      # the existing sheet is not recreated


def test_a_new_review_sheet_gets_six_columns_and_the_header(monkeypatch):
    sheets = FakeSheets(existing_sheets=('NPS Scores',), column_a=[['user_uuid']])
    monkeypatch.setattr(nps_intercom, 'sheets_credentials', lambda credentials_path=None: object())
    monkeypatch.setattr(nps_intercom, 'build', lambda *a, **k: sheets)
    nps_intercom.write_to_sheets(nps_intercom.format_reviews([record()]), 'sheet-1')
    assert ('batchUpdate', {'rowCount': 2000, 'columnCount': 6}) in sheets.calls
    assert ('update', 'NPS Reviews!A1', [['user_uuid', 'country', 'date', 'quarter', 'score', 'review']]) in sheets.calls
    assert ('update', "NPS Reviews!A2", [['u1', 'RU', '2026-11-01', '2026 Q4', '9', 'Отлично!']]) in sheets.calls


def test_a_failed_sheet_write_raises_instead_of_being_swallowed(monkeypatch):
    def broken(*a, **k):
        raise RuntimeError('HttpError 403: Request had insufficient authentication scopes.')
    monkeypatch.setattr(nps_intercom, 'write_to_sheets', broken)
    with pytest.raises(RuntimeError, match='insufficient authentication scopes'):
        list(nps_intercom.WriteReviewsToSheets('sheet-1').process(None, reviews_as_list=[record()]))


def test_sheets_credentials_on_a_worker_mint_a_scoped_token_through_the_iam_credentials_api(monkeypatch):
    from google.auth import compute_engine
    from google.oauth2 import service_account as sa_module

    class WorkerCredentials(compute_engine.Credentials):
        service_account_email = '986072438729-compute@developer.gserviceaccount.com'

        def refresh(self, request):
            self.token = 'worker-cloud-platform-token'

    class FakeResponse:
        status_code = 200
        text = ''

        def json(self):
            return {'accessToken': 'minted-spreadsheets-token'}

    calls = []
    monkeypatch.setattr(nps_intercom.google.auth, 'default', lambda scopes=None: (WorkerCredentials(), 'healbe-1071'))
    monkeypatch.setattr(nps_intercom.requests, 'post',
                        lambda url, **kw: calls.append((url, kw)) or FakeResponse())
    credentials = nps_intercom.sheets_credentials()
    assert credentials.token == 'minted-spreadsheets-token'
    url, kw = calls[0]
    assert url == ('https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/'
                   '986072438729-compute@developer.gserviceaccount.com:generateAccessToken')
    assert kw['headers']['Authorization'] == 'Bearer worker-cloud-platform-token'
    assert kw['json'] == {'scope': ['https://www.googleapis.com/auth/spreadsheets'], 'lifetime': '3600s'}


def test_sheets_credentials_with_a_key_file_or_a_local_user(monkeypatch):
    class KeyCredentials:
        def __init__(self, path=None, scopes=None):
            self.path, self.scopes = path, scopes

        def with_scopes(self, scopes):
            return KeyCredentials(self.path, scopes)

        @classmethod
        def from_service_account_file(cls, path, scopes=None):
            return cls(path, scopes)

    monkeypatch.setattr(nps_intercom.service_account, 'Credentials', KeyCredentials)
    monkeypatch.setattr(nps_intercom.google.auth, 'default', lambda scopes=None: (KeyCredentials('adc-key'), 'p'))
    assert nps_intercom.sheets_credentials().scopes == ['https://www.googleapis.com/auth/spreadsheets']   # ADC = a key
    assert nps_intercom.sheets_credentials('/path/key.json').path == '/path/key.json'
    asked = []

    class UserCredentials:
        def __init__(self, scopes):
            asked.append(scopes)
    monkeypatch.setattr(nps_intercom.google.auth, 'default', lambda scopes=None: (UserCredentials(scopes), 'p'))
    nps_intercom.sheets_credentials()                                                                           # ADC = a user
    assert asked == [None, ['https://www.googleapis.com/auth/spreadsheets']]


def test_generate_access_token_failure_explains_the_missing_role(monkeypatch):
    from google.auth import compute_engine

    class WorkerCredentials(compute_engine.Credentials):
        service_account_email = 'sa@project.iam.gserviceaccount.com'

        def refresh(self, request):
            self.token = 'worker-token'

    class FakeResponse:
        status_code = 403
        text = "Permission 'iam.serviceAccounts.getAccessToken' denied on resource"

        def json(self):
            return {}

    monkeypatch.setattr(nps_intercom.google.auth, 'default', lambda scopes=None: (WorkerCredentials(), 'p'))
    monkeypatch.setattr(nps_intercom.requests, 'post', lambda url, **kw: FakeResponse())
    with pytest.raises(RuntimeError, match='getAccessToken'):
        nps_intercom.sheets_credentials()
