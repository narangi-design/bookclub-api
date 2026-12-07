from datetime import date, timedelta

import pytest

from club import club_state

TODAY = date(2026, 12, 7)
CURRENT = {'id': 2, 'elected_poll_id': 5, 'elected_at': '2026-11-01'}
POLLS = [{'id': i, 'date': '2026-01-01', 'winner_book_id': None} for i in range(1, 6)]


def _new_poll(days_ago: int, winner_book_id=None, poll_id=6):
    return {'id': poll_id, 'date': (TODAY - timedelta(days=days_ago)).isoformat(), 'winner_book_id': winner_book_id}


def test_reading_when_nothing_happened_since_the_current_book():
    assert club_state(CURRENT, POLLS, TODAY) == 'reading'


@pytest.mark.parametrize('days_ago', [0, 1])
def test_choosing_while_a_newer_poll_is_running(days_ago):
    assert club_state(CURRENT, POLLS + [_new_poll(days_ago)], TODAY) == 'choosing'


def test_unknown_when_the_newer_poll_is_old():
    assert club_state(CURRENT, POLLS + [_new_poll(2)], TODAY) == 'unknown'


def test_unknown_when_the_newer_poll_already_has_a_winner():
    assert club_state(CURRENT, POLLS + [_new_poll(0, winner_book_id=3)], TODAY) == 'unknown'


def test_choosing_even_before_the_first_book_is_elected():
    assert club_state(None, [_new_poll(0)], TODAY) == 'choosing'


def test_unknown_when_nothing_is_elected():
    assert club_state(None, [], TODAY) == 'unknown'


def test_book_without_poll_id_compares_by_date():
    old = {'id': 1, 'elected_poll_id': None, 'elected_at': '2026-12-01'}
    assert club_state(old, [{'id': 1, 'date': '2026-12-01', 'winner_book_id': 1}], TODAY) == 'reading'
    assert club_state(old, [_new_poll(0, poll_id=1)], TODAY) == 'choosing'
