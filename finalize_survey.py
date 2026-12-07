"""Closes the year's Book of the Year survey, one step per run — whichever
step the year is at (the bot's /finalize, or `python finalize_survey.py`):

1. Before the year's deadline (its `surveys` row): nothing — status 'still_open'.
2. After it, not counted yet: aggregates survey_response_books into
   award_votes/award_events, so the dashboard picks the year up — status
   'finalized'. If two or more books tie for the most "favorite" votes, also
   opens the «Книга года» second round (a survey_tiebreaks row with its
   candidates, deadline the row's tiebreak_deadline). The anti-award never gets one:
   tied anti-books simply share the place.
3. Second round still running: nothing — status 'pending_tiebreak'.
4. Second round past its deadline: tallies survey_tiebreak_votes into
   award_votes.round2_votes and sets is_winner — status 'tiebreak_closed'.
   If the second round ties again (or nobody voted), nothing is written —
   status 'tiebreak_tied', settle it by hand in the DB (very unlikely).
5. All done: nothing — status 'already_closed'.

So it's safe to run any number of times: each run either does the next
step or reports where things stand. Never a blind delete+reinsert (that
would wipe round2_votes/is_winner and hit survey_tiebreaks' unique (year)).

`run_finalize_survey(cursor)` is the reusable core, behind both this file's
CLI and `POST /api/bot/survey/finalize` in main.py.

Usage:
    python finalize_survey.py
"""
from datetime import datetime, timezone

from dotenv import load_dotenv

from db import db
from survey import MOSCOW_TZ, current_survey, survey_is_closed, tally_votes, find_leaders

load_dotenv()


def run_finalize_survey(cursor) -> dict:
    """Does the actual work against an open cursor — no connection lifecycle,
    no printing, so the same logic serves both the CLI and the HTTP endpoint.
    Does not commit; the caller owns the transaction."""
    survey = current_survey(cursor)
    if survey is None:
        raise RuntimeError('В таблице surveys нет ни одного года — заведи его prepare_survey_candidates.py')
    year = survey['year']

    cursor.execute('SELECT 1 FROM award_events WHERE year = %s', (year,))
    already_closed = cursor.fetchone() is not None

    cursor.execute('SELECT id, deadline FROM survey_tiebreaks WHERE year = %s AND resolved = false', (year,))
    tiebreak = cursor.fetchone()

    if already_closed and tiebreak:
        if datetime.now(timezone.utc) <= tiebreak['deadline']:
            return {'status': 'pending_tiebreak', 'tiebreak_deadline': tiebreak['deadline'].astimezone(MOSCOW_TZ).isoformat()}
        return _close_tiebreak(cursor, year, tiebreak['id'])
    if already_closed:
        return {'status': 'already_closed'}
    # Answers are still coming in — counting now would freeze the year on a
    # partial tally (a later run is a no-op once award_events exists)
    if not survey_is_closed(survey):
        return {'status': 'still_open', 'deadline': survey['deadline'].isoformat()}

    cursor.execute(
        '''
        SELECT srb.book_id, srb.kind
        FROM survey_response_books srb
        JOIN survey_responses sr ON sr.id = srb.response_id
        WHERE sr.year = %s
        ''',
        (year,),
    )
    tallies = tally_votes([(r['book_id'], r['kind']) for r in cursor.fetchall()])

    cursor.execute('SELECT book_id FROM survey_candidates WHERE year = %s', (year,))
    for r in cursor.fetchall():
        tallies.setdefault(r['book_id'], {'liked': 0, 'disliked': 0})

    liked_counts = {book_id: t['liked'] for book_id, t in tallies.items()}
    favorite_leaders = find_leaders(liked_counts)

    for book_id, t in tallies.items():
        is_winner = len(favorite_leaders) == 1 and book_id == favorite_leaders[0]
        cursor.execute(
            '''
            INSERT INTO award_votes (year, book_id, liked_votes, disliked_votes, round2_votes, is_winner)
            VALUES (%s, %s, %s, %s, NULL, %s)
            ''',
            (year, book_id, t['liked'], t['disliked'], is_winner),
        )

    cursor.execute('SELECT COUNT(*) AS n FROM survey_responses WHERE year = %s', (year,))
    total_voters = cursor.fetchone()['n']
    cursor.execute('INSERT INTO award_events (year, total_voters) VALUES (%s, %s)', (year, total_voters))

    tiebreak_deadline = survey['tiebreak_deadline']
    tiebreak_opened = len(favorite_leaders) > 1
    if tiebreak_opened:
        cursor.execute(
            'INSERT INTO survey_tiebreaks (year, deadline) VALUES (%s, %s) RETURNING id',
            (year, tiebreak_deadline),
        )
        tiebreak_id = cursor.fetchone()['id']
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


def _close_tiebreak(cursor, year: int, tiebreak_id: int) -> dict:
    """Step 4: the «Книга года» second round is past its deadline — write its
    votes into award_votes.round2_votes and pick the winner."""
    cursor.execute('SELECT book_id FROM survey_tiebreak_candidates WHERE tiebreak_id = %s', (tiebreak_id,))
    vote_counts = {r['book_id']: 0 for r in cursor.fetchall()}

    cursor.execute('SELECT book_id FROM survey_tiebreak_votes WHERE tiebreak_id = %s', (tiebreak_id,))
    for r in cursor.fetchall():
        vote_counts[r['book_id']] = vote_counts.get(r['book_id'], 0) + 1

    leaders = find_leaders(vote_counts)
    if len(leaders) != 1:
        return {'status': 'tiebreak_tied', 'leader_book_ids': leaders}

    winner_id = leaders[0]
    for book_id, votes in vote_counts.items():
        cursor.execute(
            'UPDATE award_votes SET round2_votes = %s WHERE year = %s AND book_id = %s',
            (votes, year, book_id),
        )
    cursor.execute(
        'UPDATE award_votes SET is_winner = (book_id = %s) WHERE year = %s AND book_id = ANY(%s)',
        (winner_id, year, list(vote_counts.keys())),
    )
    cursor.execute('UPDATE survey_tiebreaks SET resolved = true WHERE id = %s', (tiebreak_id,))
    return {'status': 'tiebreak_closed', 'winner_book_id': winner_id}


def main():
    with db() as cursor:
        result = run_finalize_survey(cursor)
        year = current_survey(cursor)['year']

    status = result['status']
    if status == 'still_open':
        print(f"Приём ответов за {year} год ещё идёт (до {result['deadline']}) — считать рано.")
    elif status == 'pending_tiebreak':
        print(f"Второй тур за «Книгу года» ещё идёт (до {result['tiebreak_deadline']}) — запусти после дедлайна.")
    elif status == 'tiebreak_closed':
        print(f"Второй тур закрыт, победитель book_id={result['winner_book_id']}.")
    elif status == 'tiebreak_tied':
        print(f"[!] Второй тур тоже закончился ничьей или без голосов ({result['leader_book_ids']}) — "
              f"ничего не проставлено, реши вручную через SQL.")
    elif status == 'already_closed':
        print(f'Год {year} уже посчитан, пересчитывать нечего.')
    else:
        if result['tiebreak_opened']:
            print(f"Ничья за «Книгу года» — открыт второй тур, дедлайн {result['tiebreak_deadline']}.")
        print(f"Готово: {year} год посчитан, {result['total_voters']} проголосовавших, "
              f"{result['books_counted']} книг в award_votes.")


if __name__ == '__main__':
    main()
