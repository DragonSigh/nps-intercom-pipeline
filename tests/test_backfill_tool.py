"""The backfill tool writes UTF-8 JSON lines: an emoji survives the BigQuery load, a line separator stays escaped."""
import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import backfill_reviews  # noqa: E402
import nps_intercom  # noqa: E402
from backfill_reviews import replied_branch_conversations  # noqa: E402


def record(text):
    return {'conversation_id': 'c1', 'receipt_id': 'r1', 'user_uuid': 'u1', 'user_external_id': None,
            'user_name': 'Имя', 'user_email': 'e@example.com', 'country': 'RU',
            'survey_received_at': datetime(2026, 1, 2, 3, 4, 5), 'date': datetime(2026, 1, 3, 4, 5, 6),
            'score': 9, 'category': 'promoter', 'review': text, 'source': 'survey_chat'}


def test_emoji_is_written_as_utf8_not_as_a_surrogate_pair():
    line = backfill_reviews.ndjson_line(record('Отлично 👍'))
    assert '👍' in line and '\\ud83d' not in line and '\\udc4d' not in line
    assert json.loads(line)['review'] == 'Отлично 👍'


def test_line_separators_are_escaped_and_the_line_has_no_line_break():
    text = 'первая\u2028вторая\u2029третья\nчетвёртая\rпятая'
    line = backfill_reviews.ndjson_line(record(text))
    for char in ('\n', '\r', '\u2028', '\u2029'):
        assert char not in line
    assert '\\u2028' in line and '\\u2029' in line
    assert json.loads(line)['review'] == text


def test_every_column_is_in_the_line_in_the_schema_order():
    row = json.loads(backfill_reviews.ndjson_line(record('текст')))
    assert list(row) == backfill_reviews.COLUMNS
    assert row['survey_received_at'] == '2026-01-02 03:04:05' and row['answered_at'] == '2026-01-03 04:05:06'


def test_the_tool_reads_the_same_conversations_as_the_pipeline():
    receipts = nps_intercom.ReceiptIndex()
    receipts.found = True
    receipts.branches = [
        {'receipt_id': 'a', 'conversation_id': 'c1', 'replied': True},   # reply in the window of the send
        {'receipt_id': 'b', 'conversation_id': 'c2', 'replied': False},  # reply event of another window only
        {'receipt_id': 'c', 'conversation_id': 'c3', 'replied': False},  # never replied
        {'receipt_id': 'd', 'conversation_id': '', 'replied': True},
    ]
    receipts.reply_events = {'b'}

    class Recording:
        def __init__(self):
            self.asked = []

        def get_conversation(self, conversation_id):
            self.asked.append(conversation_id)
            return {}

    service = Recording()
    nps_intercom.collect_reviews(service, [], receipts, [], pause=0)
    assert set(service.asked) == {'c1', 'c2'}
    assert set(replied_branch_conversations(receipts)) == set(service.asked)
