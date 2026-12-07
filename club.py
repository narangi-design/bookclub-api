"""What the club is doing right now — the one definition behind
GET /api/club-status, shared by the bot (welcome message, /meeting) and the
site's dashboard. Pure functions, unit-tested in test_club.py.

The current book is the most recently elected one (latest elected_at, ties
broken by the later poll) — picked in SQL, see get_club_status in main.py."""
from datetime import date, timedelta


def is_poll_running(poll: dict, today: date) -> bool:
    """A Telegram poll stays open exactly a day (open_period in the bot), but
    polls.date has no time — so "still open" ≈ created today or yesterday and
    no winner yet."""
    if poll.get('winner_book_id'):
        return False
    return date.fromisoformat(str(poll['date'])[:10]) >= today - timedelta(days=1)


def club_state(current_book: dict | None, polls: list[dict], today: date) -> str:
    """'choosing' — a poll started after the current book was elected is still
    open; 'reading' — nothing has happened since; 'unknown' — a later poll
    exists but ended without a winner (a tie awaiting its runoff, results never
    saved) or nothing has been elected yet."""
    if current_book is None:
        newer = polls
    elif current_book.get('elected_poll_id'):
        # by id, not date: a new poll on the same day can't be told apart by its DATE
        newer = [p for p in polls if p['id'] > current_book['elected_poll_id']]
    else:
        newer = [p for p in polls if str(p['date'])[:10] > str(current_book['elected_at'])[:10]]
    if any(is_poll_running(p, today) for p in newer):
        return 'choosing'
    if newer or current_book is None:
        return 'unknown'
    return 'reading'
