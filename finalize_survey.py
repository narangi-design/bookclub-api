"""Aggregates survey_response_books into award_votes/award_events for
SURVEY_YEAR, so the existing AwardCard dashboard component picks the year
up. If two or more books are tied for the most "favorite" votes, creates a
survey_tiebreaks row (candidates only, no winner yet) — run close_tiebreak.py
after its deadline passes. The anti-award never gets a second round: tied
anti-books simply share the place.

`run_finalize_survey(cursor)` is the reusable core, called both by this
file's CLI (`python finalize_survey.py`, run manually) and by
`POST /api/bot/survey/finalize` in main.py (triggered by the bot's
/finalize command) — same logic, two entry points, so it can be run either
way without duplicating it.

NOT a blind delete+reinsert on every run — see the early-exit checks below.
A naive rerun would wipe out round2_votes/is_winner already written by
close_tiebreak.py and crash on survey_tiebreaks' unique (year)
constraint. Refuses to run before SURVEY_DEADLINE (status 'still_open').
Safe to re-run: if the year is already closed (an award_events
row exists) and there's no unresolved tiebreak, it's a no-op.

Usage:
    python finalize_survey.py
"""

from dotenv import load_dotenv

from db import get_connection
from main import SURVEY_YEAR, SURVEY_DEADLINE, TIEBREAK_DEADLINE, _survey_is_closed
from survey import tally_votes, find_leaders

load_dotenv()


def run_finalize_survey(cursor) -> dict:
    """Does the actual work against an open cursor — no connection lifecycle,
    no printing, so the same logic serves both the CLI and the HTTP endpoint.
    Does not commit; the caller owns the transaction."""
    cursor.execute('SELECT 1 FROM award_events WHERE year = %s', (SURVEY_YEAR,))
    already_closed = cursor.fetchone() is not None

    cursor.execute('SELECT 1 FROM survey_tiebreaks WHERE year = %s AND resolved = false', (SURVEY_YEAR,))
    tiebreak_pending = cursor.fetchone() is not None

    if already_closed and tiebreak_pending:
        return {'status': 'pending_tiebreak'}
    if already_closed:
        return {'status': 'already_closed'}
    # Answers are still coming in — counting now would freeze the year on a
    # partial tally (a later run is a no-op once award_events exists)
    if not _survey_is_closed():
        return {'status': 'still_open', 'deadline': SURVEY_DEADLINE.isoformat()}

    cursor.execute(
        '''
        SELECT srb.book_id, srb.kind
        FROM survey_response_books srb
        JOIN survey_responses sr ON sr.id = srb.response_id
        WHERE sr.year = %s
        ''',
        (SURVEY_YEAR,),
    )
    tallies = tally_votes(cursor.fetchall())

    cursor.execute('SELECT book_id FROM survey_candidates WHERE year = %s', (SURVEY_YEAR,))
    for (book_id,) in cursor.fetchall():
        tallies.setdefault(book_id, {'liked': 0, 'disliked': 0})

    liked_counts = {book_id: t['liked'] for book_id, t in tallies.items()}
    favorite_leaders = find_leaders(liked_counts)

    for book_id, t in tallies.items():
        is_winner = len(favorite_leaders) == 1 and book_id == favorite_leaders[0]
        cursor.execute(
            '''
            INSERT INTO award_votes (year, book_id, liked_votes, disliked_votes, round2_votes, is_winner)
            VALUES (%s, %s, %s, %s, NULL, %s)
            ''',
            (SURVEY_YEAR, book_id, t['liked'], t['disliked'], is_winner),
        )

    cursor.execute('SELECT COUNT(*) FROM survey_responses WHERE year = %s', (SURVEY_YEAR,))
    total_voters = cursor.fetchone()[0]
    cursor.execute('INSERT INTO award_events (year, total_voters) VALUES (%s, %s)', (SURVEY_YEAR, total_voters))

    tiebreak_deadline = TIEBREAK_DEADLINE
    tiebreak_opened = len(favorite_leaders) > 1
    if tiebreak_opened:
        cursor.execute(
            'INSERT INTO survey_tiebreaks (year, deadline) VALUES (%s, %s) RETURNING id',
            (SURVEY_YEAR, tiebreak_deadline),
        )
        tiebreak_id = cursor.fetchone()[0]
        for book_id in favorite_leaders:
            cursor.execute(
                'INSERT INTO survey_tiebreak_candidates (tiebreak_id, book_id) VALUES (%s, %s)',
                (tiebreak_id, book_id),
            )

    return {
        'status': 'finalized',
        'total_voters': total_voters,
        'books_counted': len(tallies),
        'tiebreak_opened': tiebreak_opened,
        'tiebreak_deadline': tiebreak_deadline.isoformat() if tiebreak_opened else None,
    }


def main():
    conn = get_connection()
    cursor = conn.cursor()
    try:
        result = run_finalize_survey(cursor)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    if result['status'] == 'pending_tiebreak':
        print(f"Год {SURVEY_YEAR} уже закрыт, но второй тур за «Книгу года» ещё идёт. "
              f"Дождись его дедлайна, запусти close_tiebreak.py — пересчитывать здесь нечего.")
    elif result['status'] == 'still_open':
        print(f"Приём ответов за {SURVEY_YEAR} год ещё идёт (до {result['deadline']}) — считать рано.")
    elif result['status'] == 'already_closed':
        print(f'Год {SURVEY_YEAR} уже посчитан, пересчитывать нечего.')
    else:
        if result['tiebreak_opened']:
            print(f"Ничья за «Книгу года» — открыт второй тур, дедлайн {result['tiebreak_deadline']}.")
        print(f"Готово: {SURVEY_YEAR} год посчитан, {result['total_voters']} проголосовавших, "
              f"{result['books_counted']} книг в award_votes.")


if __name__ == '__main__':
    main()
