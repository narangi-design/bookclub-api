"""The Book of the Year survey: the current year's settings (read from the
`surveys` table) and pure helpers — vote tallying, tie detection, and the
"which year was this book actually discussed in" heuristic used to build the
yearly candidate list. main.py and the survey scripts all take the year and
deadlines from here."""
from datetime import date, datetime, time, timedelta, timezone

# The club lives on Moscow time: "до 8 января" means until the end of 8 Jan there
# (a UTC 23:59 deadline showed up as 11 January on members' screens)
MOSCOW_TZ = timezone(timedelta(hours=3), 'MSK')

# The usual dates, for a year's `surveys` row made by prepare_survey_candidates.py:
# answers until 8 January, the «Книга года» second round (if any) until 10 January.
# Both are fixed dates rather than "N days after finalizing", so they can be
# announced in advance.
DEFAULT_DEADLINE = (1, 8)
DEFAULT_TIEBREAK_DEADLINE = (1, 10)


def end_of_day(day: date) -> datetime:
    """23:59:59 Moscow time on `day` — every survey deadline is the end of a day."""
    return datetime.combine(day, time(23, 59, 59), tzinfo=MOSCOW_TZ)


def default_deadlines(year: int) -> tuple[datetime, datetime]:
    """(answers deadline, second-round deadline) for `year`'s survey, held in January of year + 1."""
    return (end_of_day(date(year + 1, *DEFAULT_DEADLINE)),
            end_of_day(date(year + 1, *DEFAULT_TIEBREAK_DEADLINE)))


def current_survey(cursor) -> dict | None:
    """The latest year's `surveys` row — {year, deadline, tiebreak_deadline,
    opened_at} with the deadlines on Moscow time; None if there's none yet."""
    cursor.execute('SELECT year, deadline, tiebreak_deadline, opened_at FROM surveys ORDER BY year DESC LIMIT 1')
    row = cursor.fetchone()
    if row is None:
        return None
    return {**row,
            'deadline': row['deadline'].astimezone(MOSCOW_TZ),
            'tiebreak_deadline': row['tiebreak_deadline'].astimezone(MOSCOW_TZ)}


def survey_is_closed(survey: dict) -> bool:
    return datetime.now(timezone.utc) > survey['deadline']


def tally_votes(rows: list[tuple[int, str]]) -> dict[int, dict[str, int]]:
    """rows: (book_id, kind) pairs from survey_response_books, kind is
    'favorite' or 'least_favorite'. Returns {book_id: {'liked': n, 'disliked': n}}."""
    counts: dict[int, dict[str, int]] = {}
    for book_id, kind in rows:
        entry = counts.setdefault(book_id, {'liked': 0, 'disliked': 0})
        if kind == 'favorite':
            entry['liked'] += 1
        elif kind == 'least_favorite':
            entry['disliked'] += 1
    return counts


def find_leaders(vote_counts: dict[int, int]) -> list[int]:
    """Book ids tied for the highest vote count. Empty if there are no
    candidates, or if the max is 0 (nobody voted in that category)."""
    if not vote_counts:
        return []
    max_votes = max(vote_counts.values())
    if max_votes == 0:
        return []
    return [book_id for book_id, count in vote_counts.items() if count == max_votes]


def compute_discussion_years(books: list[dict]) -> dict[int, int | None]:
    """books: [{'id': int, 'elected_at': date}, ...]. A book's discussion
    year is approximated by the elected_at year of the NEXT book
    chronologically — the club opens a new vote right after discussing the
    current pick, so that next vote's date is a good proxy for when the
    current book was actually discussed (elected_at only marks when it was
    picked to read next, not when it was discussed). The most recently
    elected book has no successor yet, so its discussion year is unknown
    (None) — always needs a human call."""
    ordered = sorted(books, key=lambda b: b['elected_at'])
    result: dict[int, int | None] = {}
    for i, book in enumerate(ordered):
        result[book['id']] = ordered[i + 1]['elected_at'].year if i + 1 < len(ordered) else None
    return result
