"""Import an old (Google Forms) "Книга года" survey into the survey tables.

Usage (inside the api container):
  python import_survey_year.py <year> <file.tsv> [--dry-run] [--alias 'Название в форме=Название в базе' ...]

The TSV is the Google Forms export: a header row, then one anonymous answer
per row (quoted multi-line cells allowed). Columns are found by their header
(the form's questions), in any order. Book cells are comma-separated titles,
matched to that year's award_votes books. A books-read answer that isn't a
plain number ("5-6", "3,5") keeps its first whole number.

Writes survey_candidates (the year's award_votes books), survey_responses with
member_id NULL and survey_response_books. Never touches award_votes/award_events:
instead it checks that the imported answers tally to exactly the stored results
and the stored voter count, and rolls everything back if they don't.
"""
import csv
import re
import sys
from collections import Counter

from db import get_connection

# Titles that contain a comma, so a naive split on "," would break them
COMMA_TITLES = ['Люди, которые всегда со мной']
# Open texts that are form filler, not messages
SKIP_TEXTS = {'комментарий и пожелание'}


def norm(title):
    return re.sub(r'[^а-яa-z0-9]', '', title.lower().replace('ё', 'е'))


def split_titles(cell):
    for t in COMMA_TITLES:
        cell = cell.replace(t, t.replace(',', '\x00'))
    return [t.strip().replace('\x00', ',') for t in cell.split(',') if t.strip()]


# Header keyword → field
COLUMNS = {'зацепили': 'favorites', 'не попали': 'least', 'комментари': 'text', 'сколько книг': 'count'}


def read_answers(path):
    with open(path, encoding='utf-8', newline='') as f:
        header, *rows = [r for r in csv.reader(f, delimiter='\t') if any(c.strip() for c in r)]
    index = {}
    for i, name in enumerate(header):
        for key, field in COLUMNS.items():
            if key in name.lower():
                index[field] = i
    missing = set(COLUMNS.values()) - set(index)
    if missing:
        sys.exit(f'Не нашёл колонки {sorted(missing)} в заголовке: {header}')
    return [{field: (r[i] if i < len(r) else '') for field, i in index.items()} for r in rows]


def parse_count(value):
    match = re.match(r'\s*(\d+)', value)
    return int(match.group(1)) if match else None


def main():
    year, path = int(sys.argv[1]), sys.argv[2]
    dry_run = '--dry-run' in sys.argv
    # The form sometimes names a book differently from the books table
    aliases = {norm(a.split('=', 1)[0]): norm(a.split('=', 1)[1])
               for flag, a in zip(sys.argv, sys.argv[1:]) if flag == '--alias'}
    rows = read_answers(path)

    conn = get_connection()
    cursor = conn.cursor()
    try:
        cursor.execute('SELECT COUNT(*) FROM survey_responses WHERE year = %s', (year,))
        if cursor.fetchone()[0]:
            sys.exit(f'В survey_responses уже есть ответы за {year}, импорт отменён')

        cursor.execute(
            'SELECT v.book_id, b.title, v.liked_votes, v.disliked_votes FROM award_votes v '
            'JOIN books b ON b.id = v.book_id WHERE v.year = %s', (year,))
        stored = {book_id: (title, liked, disliked) for book_id, title, liked, disliked in cursor.fetchall()}
        by_title = {norm(title): book_id for book_id, (title, _, _) in stored.items()}

        liked, disliked, unknown = Counter(), Counter(), set()
        answers = []
        for row in rows:
            fav_cell, least_cell, text, count = row['favorites'], row['least'], row['text'], row['count']
            picks = []
            for kind, cell, counter in (('favorite', fav_cell, liked), ('least_favorite', least_cell, disliked)):
                for title in split_titles(cell):
                    book_id = by_title.get(aliases.get(norm(title), norm(title)))
                    if book_id is None:
                        unknown.add(title)
                        continue
                    picks.append((book_id, kind))
                    counter[book_id] += 1
            text = text.strip()
            if text.lower() in SKIP_TEXTS:
                text = ''
            answers.append((parse_count(count), text or None, picks))
        if unknown:
            sys.exit(f'Не нашёл среди книг {year} года: {sorted(unknown)}')

        mismatches = [
            f'«{title}»: в базе {db_l}/{db_d or 0}, в ответах {liked[book_id]}/{disliked[book_id]}'
            for book_id, (title, db_l, db_d) in stored.items()
            if (db_l, db_d or 0) != (liked[book_id], disliked[book_id])
        ]
        cursor.execute('SELECT total_voters FROM award_events WHERE year = %s', (year,))
        row = cursor.fetchone()
        if row and row[0] != len(answers):
            mismatches.append(f'проголосовало: в базе {row[0]}, ответов {len(answers)}')
        if mismatches:
            sys.exit('Ответы не сходятся с итогами в базе, ничего не записано:\n  ' + '\n  '.join(mismatches))

        for book_id in stored:
            cursor.execute(
                'INSERT INTO survey_candidates (year, book_id) VALUES (%s, %s) ON CONFLICT DO NOTHING', (year, book_id))
        for count, text, picks in answers:
            cursor.execute(
                'INSERT INTO survey_responses (year, member_id, books_read_count, open_text) '
                'VALUES (%s, NULL, %s, %s) RETURNING id', (year, count, text))
            response_id = cursor.fetchone()[0]
            for book_id, kind in set(picks):
                cursor.execute(
                    'INSERT INTO survey_response_books (response_id, book_id, kind) VALUES (%s, %s, %s)',
                    (response_id, book_id, kind))

        counts = [c for c, _, _ in answers if c is not None]
        print(f'{year}: {len(answers)} ответов, {len(stored)} книг, '
              f'посланий {sum(1 for _, t, _ in answers if t)}, '
              f'в среднем прочитано {sum(counts) / len(counts):.1f}; итоги сходятся с базой')
        if dry_run:
            conn.rollback()
            print('--dry-run: ничего не записано')
        else:
            conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == '__main__':
    main()
