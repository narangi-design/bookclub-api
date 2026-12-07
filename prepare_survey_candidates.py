"""Run by hand before opening the year's Book of the Year survey (before
/survey_start): sets the year up in `surveys` — the year with the latest row
is the current one everywhere (site, api, bot) — and builds a draft
candidate list for it by
approximating each read book's discussion date as the elected_at date of the
NEXT book (the club opens a new vote right after discussing the current
pick — see survey.compute_discussion_years), then inserts the draft into
survey_candidates.

Review the printed list — especially books flagged as near a year boundary,
and the most recently elected book (no successor yet, always flagged
separately) — and adjust survey_candidates by hand (INSERT/DELETE) before the
survey opens if the heuristic got something wrong.

Usage:
    python prepare_survey_candidates.py 2027
    python prepare_survey_candidates.py 2027 --deadline 2028-01-09 --tiebreak 2028-01-11

The deadlines are days, each lasting until 23:59 Moscow time; by default
8 and 10 January of the next year (survey.DEFAULT_*). Re-running with other
dates moves them, also after the survey has opened (opened_at is kept).

Reads DATABASE_URL from the environment, same as main.py. Safe to re-run for
the same year before the survey opens (upserts, doesn't duplicate) — but note
it will NOT remove a book you deleted from survey_candidates by hand if the
heuristic still thinks it belongs; re-review the printed list after
re-running.
"""
import argparse
from datetime import date

from dotenv import load_dotenv

from db import db
from survey import compute_discussion_years, default_deadlines, end_of_day

load_dotenv()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('year', type=int)
    parser.add_argument('--deadline', type=date.fromisoformat, help='last day for answers, YYYY-MM-DD')
    parser.add_argument('--tiebreak', type=date.fromisoformat, help='last day of the second round, YYYY-MM-DD')
    args = parser.parse_args()
    year = args.year
    deadline, tiebreak_deadline = default_deadlines(year)
    if args.deadline:
        deadline = end_of_day(args.deadline)
    if args.tiebreak:
        tiebreak_deadline = end_of_day(args.tiebreak)
    if tiebreak_deadline <= deadline:
        parser.error('второй тур должен заканчиваться позже основного дедлайна')

    with db() as cursor:
        cursor.execute(
            '''
            INSERT INTO surveys (year, deadline, tiebreak_deadline) VALUES (%s, %s, %s)
            ON CONFLICT (year) DO UPDATE SET deadline = EXCLUDED.deadline, tiebreak_deadline = EXCLUDED.tiebreak_deadline
            ''',
            (year, deadline, tiebreak_deadline),
        )
        print(f'Премия {year}: ответы до {deadline:%d.%m.%Y %H:%M}, второй тур до {tiebreak_deadline:%d.%m.%Y %H:%M} (МСК).\n')

        cursor.execute("SELECT id, elected_at FROM books WHERE status = 'read' AND elected_at IS NOT NULL")
        books = cursor.fetchall()
        books_by_id = {b['id']: b for b in books}
        discussion_years = compute_discussion_years(books)

        candidate_ids = [book_id for book_id, discussion_year in discussion_years.items() if discussion_year == year]
        candidate_ids.sort(key=lambda bid: books_by_id[bid]['elected_at'])

        print(f'Черновик кандидатов на {year} год ({len(candidate_ids)} книг):')
        for book_id in candidate_ids:
            elected_at = books_by_id[book_id]['elected_at']
            flag = ' [на стыке годов — проверь глазами]' if elected_at.month in (1, 12) else ''
            print(f'  book_id={book_id} elected_at={elected_at}{flag}')

        newest_book_id = max(books_by_id, key=lambda bid: books_by_id[bid]['elected_at']) if books_by_id else None
        if newest_book_id is not None and discussion_years.get(newest_book_id) is None:
            print(f'\n[!] book_id={newest_book_id} — самая свежая избранная книга, ещё не обсуждена (нет следующей '
                  f'книги, по которой эвристика могла бы определить дату обсуждения). В черновик не попала — реши '
                  f'сама, входит ли она в {year} год, и добавь вручную через SQL при необходимости.')

        for book_id in candidate_ids:
            cursor.execute(
                'INSERT INTO survey_candidates (year, book_id) VALUES (%s, %s) ON CONFLICT DO NOTHING',
                (year, book_id),
            )
    print(f'\nЗаписано в survey_candidates за {year} год. Поправь вручную через SQL при необходимости, '
          f'затем можно открывать премию.')


if __name__ == '__main__':
    main()
