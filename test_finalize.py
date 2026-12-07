from unittest.mock import MagicMock, patch

import finalize_survey


def _cursor(already_closed=False, tiebreak_pending=False):
    cursor = MagicMock()
    cursor.fetchone.side_effect = [(1,) if already_closed else None, (1,) if tiebreak_pending else None]
    return cursor


def test_refuses_before_deadline_without_writing():
    cursor = _cursor()
    with patch.object(finalize_survey, '_survey_is_closed', return_value=False):
        result = finalize_survey.run_finalize_survey(cursor)
    assert result['status'] == 'still_open'
    assert result['deadline'] == finalize_survey.SURVEY_DEADLINE.isoformat()
    assert not any('INSERT' in c.args[0] for c in cursor.execute.call_args_list)


def test_already_closed_wins_over_the_deadline_check():
    cursor = _cursor(already_closed=True)
    with patch.object(finalize_survey, '_survey_is_closed', return_value=False):
        assert finalize_survey.run_finalize_survey(cursor) == {'status': 'already_closed'}
