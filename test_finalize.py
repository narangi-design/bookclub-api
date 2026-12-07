from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest

import finalize_survey
from survey import default_deadlines

YEAR = 2026
_deadline, _tiebreak = default_deadlines(YEAR)
SURVEY = {'year': YEAR, 'deadline': _deadline, 'tiebreak_deadline': _tiebreak, 'opened_at': None}


@pytest.fixture(autouse=True)
def _survey_row():
    with patch.object(finalize_survey, 'current_survey', return_value=SURVEY):
        yield


def _cursor(already_closed=False, tiebreak=None, fetchall=()):
    cursor = MagicMock()
    cursor.fetchone.side_effect = [{'?column?': 1} if already_closed else None, tiebreak]
    cursor.fetchall.side_effect = list(fetchall)
    return cursor


def _writes(cursor):
    return [c.args for c in cursor.execute.call_args_list if c.args[0].lstrip().startswith(('INSERT', 'UPDATE'))]


def test_refuses_before_deadline_without_writing():
    cursor = _cursor()
    with patch.object(finalize_survey, 'survey_is_closed', return_value=False):
        result = finalize_survey.run_finalize_survey(cursor)
    assert result['status'] == 'still_open'
    assert result['deadline'] == _deadline.isoformat()
    assert not _writes(cursor)


def test_already_closed_wins_over_the_deadline_check():
    cursor = _cursor(already_closed=True)
    with patch.object(finalize_survey, 'survey_is_closed', return_value=False):
        assert finalize_survey.run_finalize_survey(cursor) == {'status': 'already_closed'}


def test_second_round_still_running_writes_nothing():
    deadline = datetime.now(timezone.utc) + timedelta(days=1)
    cursor = _cursor(already_closed=True, tiebreak={'id': 7, 'deadline': deadline})
    result = finalize_survey.run_finalize_survey(cursor)
    assert result == {'status': 'pending_tiebreak', 'tiebreak_deadline': deadline.astimezone(finalize_survey.MOSCOW_TZ).isoformat()}
    assert not _writes(cursor)


def test_second_round_past_deadline_is_closed_with_its_winner():
    deadline = datetime.now(timezone.utc) - timedelta(minutes=1)
    cursor = _cursor(
        already_closed=True, tiebreak={'id': 7, 'deadline': deadline},
        fetchall=[[{'book_id': 4}, {'book_id': 6}], [{'book_id': 6}, {'book_id': 6}, {'book_id': 4}]],
    )
    result = finalize_survey.run_finalize_survey(cursor)
    assert result == {'status': 'tiebreak_closed', 'winner_book_id': 6}
    writes = _writes(cursor)
    assert ('UPDATE award_votes SET round2_votes = %s WHERE year = %s AND book_id = %s',
            (2, YEAR, 6)) in writes
    assert any('is_winner' in sql and params[0] == 6 for sql, params in writes)
    assert ('UPDATE survey_tiebreaks SET resolved = true WHERE id = %s', (7,)) in writes


def test_second_round_tied_again_writes_nothing():
    deadline = datetime.now(timezone.utc) - timedelta(minutes=1)
    cursor = _cursor(
        already_closed=True, tiebreak={'id': 7, 'deadline': deadline},
        fetchall=[[{'book_id': 4}, {'book_id': 6}], [{'book_id': 6}, {'book_id': 4}]],
    )
    result = finalize_survey.run_finalize_survey(cursor)
    assert result['status'] == 'tiebreak_tied'
    assert sorted(result['leader_book_ids']) == [4, 6]
    assert not _writes(cursor)
