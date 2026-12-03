"""One-off, run manually after the year's "Книга года" second round has
passed its deadline: tallies survey_tiebreak_votes, writes the round-2
numbers into award_votes.round2_votes (rendered by AwardCard) and sets
is_winner. Only "Книга года" ever has a second round — tied anti-books
share the place.

If the second round itself ends in another tie (or nobody voted in it),
nothing is written automatically — resolve it by hand in the DB. This is an
intentionally unhandled, very unlikely edge case.

Usage:
    python close_tiebreak.py
"""
from datetime import datetime, timezone

from dotenv import load_dotenv

from db import get_connection
from main import SURVEY_YEAR
from survey import find_leaders

load_dotenv()


def main():
    conn = get_connection()
    cursor = conn.cursor()
    try:
        cursor.execute('SELECT id, deadline, resolved FROM survey_tiebreaks WHERE year = %s', (SURVEY_YEAR,))
        row = cursor.fetchone()
        if not row:
            print(f'Второго тура за {SURVEY_YEAR} год нет.')
            return
        tiebreak_id, deadline, resolved = row
        if resolved:
            print('Второй тур уже закрыт.')
            return
        if datetime.now(timezone.utc) <= deadline:
            print(f'Дедлайн второго тура ещё не прошёл ({deadline}).')
            return

        cursor.execute('SELECT book_id FROM survey_tiebreak_candidates WHERE tiebreak_id = %s', (tiebreak_id,))
        vote_counts = {book_id: 0 for (book_id,) in cursor.fetchall()}

        cursor.execute('SELECT book_id FROM survey_tiebreak_votes WHERE tiebreak_id = %s', (tiebreak_id,))
        for (book_id,) in cursor.fetchall():
            vote_counts[book_id] = vote_counts.get(book_id, 0) + 1

        leaders = find_leaders(vote_counts)
        if len(leaders) != 1:
            print(f'[!] Второй тур тоже закончился ничьей или без голосов ({leaders}) — ничего не проставлено '
                  f'автоматически, реши вручную через SQL.')
            return

        winner_id = leaders[0]
        for book_id, votes in vote_counts.items():
            cursor.execute(
                'UPDATE award_votes SET round2_votes = %s WHERE year = %s AND book_id = %s',
                (votes, SURVEY_YEAR, book_id),
            )
        cursor.execute(
            'UPDATE award_votes SET is_winner = (book_id = %s) WHERE year = %s AND book_id = ANY(%s)',
            (winner_id, SURVEY_YEAR, list(vote_counts.keys())),
        )

        cursor.execute('UPDATE survey_tiebreaks SET resolved = true WHERE id = %s', (tiebreak_id,))
        conn.commit()
        print(f'Второй тур закрыт, победитель book_id={winner_id}.')
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == '__main__':
    main()
