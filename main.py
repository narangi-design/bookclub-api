from fastapi import FastAPI, APIRouter, Depends, HTTPException, Header, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from starlette.concurrency import run_in_threadpool
from pydantic import BaseModel
from dotenv import load_dotenv
import hmac
import json
import mimetypes
import os
import math
import random
from datetime import date, datetime, timezone

import httpx
from io import BytesIO
from PIL import Image

from db import db, get_data
from auth import hash_password, create_access_token, get_current_user, verify_telegram_auth, is_chat_member
from matching import find_match, dedup_book_ids, search_books, TITLE_MATCH_THRESHOLD, AUTHOR_MATCH_THRESHOLD
from cover_search import find_covers, cover_url_from_ref
from club import club_state
from meetings import upcoming_meeting
from survey import current_survey, survey_is_closed
from finalize_survey import run_finalize_survey

load_dotenv()

# Added to days_since_poll so books that have never appeared in a poll
# still get a meaningful weight (otherwise days_since_poll = 0 collapses their chance)
POLL_RECENCY_BOOST = 90


def _survey(cursor) -> dict:
    """The current year's survey (see survey.current_survey); 404 before the
    first year's row exists. `opened_at` is None until the bot's /survey_start."""
    survey = current_survey(cursor)
    if survey is None:
        raise HTTPException(status_code=404, detail='Премия ещё не заведена')
    return survey


app = FastAPI()


def member_id_by_username(cursor, telegram_username: str) -> int | None:
    """The one username lookup for both the bot and the site's logins:
    Telegram usernames are case-insensitive (@Alyona and @alyona are the
    same account), so the match is too."""
    cursor.execute('SELECT id FROM members WHERE lower(telegram_username) = lower(%s)', (telegram_username,))
    row = cursor.fetchone()
    return row['id'] if row else None


def resolve_member_id(cursor, telegram_id: int, telegram_username: str | None) -> int | None:
    """Look up member by telegram_id, fall back to telegram_username, backfill id if found via username."""
    cursor.execute('SELECT id FROM members WHERE telegram_id = %s', (telegram_id,))
    row = cursor.fetchone()
    if row:
        return row['id']
    member_id = member_id_by_username(cursor, telegram_username) if telegram_username else None
    if member_id is not None:
        cursor.execute('UPDATE members SET telegram_id = %s WHERE id = %s', (telegram_id, member_id))
    return member_id


def find_or_create_member(cursor, telegram_id: int, telegram_username: str | None, telegram_fullname: str | None = None) -> int:
    member_id = resolve_member_id(cursor, telegram_id, telegram_username)
    if member_id is None:
        cursor.execute(
            'INSERT INTO members (telegram_id, telegram_username, telegram_fullname) VALUES (%s, %s, %s) RETURNING id',
            (telegram_id, telegram_username, telegram_fullname),
        )
        member_id = cursor.fetchone()['id']
    return member_id


def resolve_current_member_id(cursor, current_user: dict) -> int | None:
    """Resolve the club member (if any) behind the current session.

    Telegram sessions already carry the member id as their JWT subject.
    Password sessions carry only a `users.username`, which by convention
    matches the person's Telegram @username — so it's matched live against
    members.telegram_username on every call rather than a cached FK, since
    that column gets populated independently by bot activity (nominations,
    votes) and may only show up well after the password account was created.
    """
    if current_user['auth_method'] == 'telegram':
        return current_user['user_id']
    return member_id_by_username(cursor, current_user['name'])


def verify_bot_secret(x_bot_secret: str | None = Header(default=None)):
    secret = os.getenv('BOT_SECRET', '')
    if not x_bot_secret or not hmac.compare_digest(x_bot_secret, secret):
        raise HTTPException(status_code=403, detail='Forbidden')


def telegram_message_url(chat_id: int, message_id: int) -> str:
    """t.me/c/<chat id without its -100 prefix>/<message id> — a link to a
    message in the club's (private) supergroup."""
    return f'https://t.me/c/{str(chat_id)[4:]}/{message_id}'


origins = os.getenv('ALLOWED_ORIGINS', 'http://localhost:5173').split(',')

# The club's site is private: no search engine should index anything the api
# serves either (covers, JSON) — robots.txt and the meta tag only cover the HTML
@app.middleware('http')
async def no_index(request: Request, call_next):
    response = await call_next(request)
    response.headers['X-Robots-Tag'] = 'noindex, nofollow'
    return response


app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_methods=['GET', 'POST', 'PUT'],
    allow_headers=['*'],
)

# Book covers are stored on local disk (mounted as a volume in prod) and
# served straight back out by this same app, rather than in Supabase Storage.
# python:3.12-slim has no /etc/mime.types, so the stdlib mimetypes module
# doesn't know .webp — register it explicitly or StaticFiles serves covers
# as application/octet-stream.
mimetypes.add_type('image/webp', '.webp')
COVERS_DIR = os.getenv('COVERS_DIR', 'covers')
os.makedirs(COVERS_DIR, exist_ok=True)
app.mount('/covers', StaticFiles(directory=COVERS_DIR), name='covers')


# --- Public endpoints ---

@app.get('/api/books')
def get_books():
    return get_data('books')


# --- Bot endpoints (все защищены verify_bot_secret) ---

bot_router = APIRouter(prefix='/api/bot', dependencies=[Depends(verify_bot_secret)])

@bot_router.get('/poll-candidates')
def get_poll_candidates(n: int = 12):
    with db() as cursor:
        cursor.execute('''
            SELECT
                b.id,
                b.title,
                b.added_at,
                a.name                                AS author_name,
                COALESCE(m.telegram_username, m.telegram_fullname) AS member_display_name,
                -- sessions, not rounds: a runoff is the same vote (same rule as poll_appearances)
                COUNT(DISTINCT p.id) FILTER (WHERE p.parent_poll_id IS NULL) AS appearances_count,
                MAX(p.date)                           AS last_poll_date
            FROM books b
            LEFT JOIN authors a     ON a.id = b.author_id
            LEFT JOIN members m     ON m.id = b.added_by_member_id
            LEFT JOIN poll_votes pv ON pv.book_id = b.id
            LEFT JOIN polls p       ON p.id = pv.poll_id
            WHERE b.status = 'to_read'
            GROUP BY b.id, a.name, m.telegram_username, m.telegram_fullname
        ''')
        rows = cursor.fetchall()

    today = date.today()

    # A book's weight determines its probability of being included in the next poll.
    #
    # Inputs:
    #   days_in_list    — how long the book has been on the list. Longer wait → higher chance.
    #   days_since_poll — days since the book last appeared in a poll.
    #                     Falls back to days_in_list if the book has never been in a poll.
    #   appearances     — how many polls the book has already appeared in. More → lower priority.
    #
    # sqrt dampens the effect of large values: the difference between 100 and 400 days matters,
    # but shouldn't give a linear 4x advantage.
    #
    # POLL_RECENCY_BOOST (+90) is added to days_since_poll so that newly added books
    # that have never been in a poll don't get a near-zero weight.
    def calc_weight(book: dict) -> float:
        days_in_list = (today - book['added_at']).days if book['added_at'] else 1
        days_since_poll = (
            (today - book['last_poll_date']).days
            if book['last_poll_date'] else days_in_list
        )
        appearances = book['appearances_count'] or 0

        return (
            math.sqrt(max(days_in_list, 1))
            * math.sqrt(days_since_poll + POLL_RECENCY_BOOST)
            / math.sqrt(1 + appearances)
        )

    weighted = sorted(
        [{"book": b, "weight": calc_weight(b)} for b in rows],
        key=lambda x: x["weight"],
        reverse=True,
    )

    # Weighted sampling without replacement
    pool = list(weighted)
    selected = []
    for _ in range(min(n, len(pool))):
        total = sum(x["weight"] for x in pool)
        r = random.uniform(0, total)
        cumulative = 0
        for i, item in enumerate(pool):
            cumulative += item["weight"]
            if cumulative >= r:
                selected.append(item["book"])
                pool.pop(i)
                break

    return [
        {
            "id": b["id"],
            "title": b["title"],
            "author_name": b["author_name"],
            "member_display_name": b["member_display_name"],
        }
        for b in selected
    ]


class BotAddBookData(BaseModel):
    title: str
    author_name: str
    telegram_id: int
    telegram_username: str | None = None
    telegram_fullname: str | None = None

@bot_router.post('/books')
def bot_add_book(data: BotAddBookData):
    with db('Не удалось добавить книгу') as cursor:
        # Step 1: check for duplicate title among active books
        cursor.execute("SELECT title FROM books WHERE status != 'removed'")
        title_match = find_match(data.title, [r['title'] for r in cursor.fetchall()])
        if title_match:
            return {'exists': True, 'existing_title': title_match}

        # Step 2: find or create author
        cursor.execute('SELECT id, name FROM authors')
        author_ids = {a['name']: a['id'] for a in cursor.fetchall()}
        matched_name = find_match(data.author_name, list(author_ids), threshold=AUTHOR_MATCH_THRESHOLD)
        if matched_name:
            author_id = author_ids[matched_name]
        else:
            cursor.execute('INSERT INTO authors (name) VALUES (%s) RETURNING id', (data.author_name,))
            author_id = cursor.fetchone()['id']

        # Step 3: find or create member
        member_id = find_or_create_member(cursor, data.telegram_id, data.telegram_username, data.telegram_fullname)

        # Step 4: restore removed book or insert new one
        cursor.execute("SELECT id, title FROM books WHERE status = 'removed'")
        removed = cursor.fetchall()
        removed_match = find_match(data.title, [r['title'] for r in removed])
        if removed_match:
            book_id = next(r['id'] for r in removed if r['title'] == removed_match)
            cursor.execute(
                "UPDATE books SET status = 'to_read', added_by_member_id = %s, added_at = CURRENT_DATE, author_id = %s WHERE id = %s",
                (member_id, author_id, book_id),
            )
        else:
            cursor.execute(
                "INSERT INTO books (title, author_id, added_by_member_id, added_at, status) VALUES (%s, %s, %s, CURRENT_DATE, 'to_read') RETURNING id",
                (data.title, author_id, member_id),
            )
            book_id = cursor.fetchone()['id']

        return {'ok': True, 'book_id': book_id}


class BotCreatePollData(BaseModel):
    stage: int
    date: str
    telegram_poll_id: str
    book_ids: list[int]
    parent_poll_id: int | None = None

@bot_router.post('/polls')
def bot_create_poll(data: BotCreatePollData):
    with db('Не удалось создать опрос') as cursor:
        cursor.execute(
            'INSERT INTO polls (stage, date, telegram_poll_id, parent_poll_id) VALUES (%s, %s, %s, %s) RETURNING id',
            (data.stage, data.date, data.telegram_poll_id, data.parent_poll_id),
        )
        poll_id = cursor.fetchone()['id']
        for i, book_id in enumerate(dedup_book_ids(data.book_ids)):
            cursor.execute(
                'INSERT INTO poll_book_options (poll_id, option_index, book_id) VALUES (%s, %s, %s)',
                (poll_id, i, book_id),
            )
        return {'ok': True, 'poll_id': poll_id}


class PollOptionResult(BaseModel):
    option_index: int
    votes_count: int

class BotSavePollResultsData(BaseModel):
    telegram_poll_id: str
    total_voters: int
    options: list[PollOptionResult]

@bot_router.post('/polls/results')
def bot_save_poll_results(data: BotSavePollResultsData):
    with db('Не удалось сохранить результаты') as cursor:
        cursor.execute('SELECT id, date, parent_poll_id FROM polls WHERE telegram_poll_id = %s', (data.telegram_poll_id,))
        poll = cursor.fetchone()
        if not poll:
            raise HTTPException(status_code=404, detail='Poll not found')
        poll_id = poll['id']

        cursor.execute('UPDATE polls SET total_voters = %s WHERE id = %s', (data.total_voters, poll_id))

        # Idempotent: votes are stored once, a repeat call just re-reads them
        cursor.execute('SELECT 1 FROM poll_votes WHERE poll_id = %s LIMIT 1', (poll_id,))
        if cursor.fetchone() is None:
            cursor.execute('SELECT option_index, book_id FROM poll_book_options WHERE poll_id = %s', (poll_id,))
            option_to_book = {r['option_index']: r['book_id'] for r in cursor.fetchall()}
            for opt in data.options:
                book_id = option_to_book.get(opt.option_index)
                if book_id is not None:
                    cursor.execute(
                        'INSERT INTO poll_votes (poll_id, book_id, votes_count) VALUES (%s, %s, %s)',
                        (poll_id, book_id, opt.votes_count),
                    )

        cursor.execute('''
            SELECT pv.book_id, pv.votes_count, b.title, a.name AS author_name, m.telegram_username
            FROM poll_votes pv
            JOIN books b ON b.id = pv.book_id
            LEFT JOIN authors a ON a.id = b.author_id
            LEFT JOIN members m ON m.id = b.added_by_member_id
            WHERE pv.poll_id = %s
        ''', (poll_id,))
        vote_rows = cursor.fetchall()
        max_votes = max((r['votes_count'] for r in vote_rows), default=0)
        top_books = [r for r in vote_rows if r['votes_count'] == max_votes]

        winner_info = None
        tied_books = None

        if len(top_books) > 1:
            tied_books = [
                {'id': r['book_id'], 'title': r['title'], 'author_name': r['author_name'], 'votes': r['votes_count']}
                for r in top_books
            ]
        elif top_books:
            winner = top_books[0]
            winner_book_id = winner['book_id']
            cursor.execute('UPDATE polls SET winner_book_id = %s WHERE id = %s', (winner_book_id, poll_id))
            if poll['parent_poll_id']:
                cursor.execute('UPDATE polls SET winner_book_id = %s WHERE id = %s', (winner_book_id, poll['parent_poll_id']))
            cursor.execute(
                "UPDATE books SET status = 'read', elected_poll_id = %s, elected_at = %s WHERE id = %s",
                (poll_id, poll['date'], winner_book_id),
            )
            cursor.execute("""
                SELECT b.added_at, b.cover_url, m.telegram_fullname,
                       (SELECT COUNT(*)
                        FROM poll_votes pv2
                        JOIN polls p2 ON p2.id = pv2.poll_id
                        WHERE pv2.book_id = b.id AND p2.parent_poll_id IS NULL) AS poll_appearances
                FROM books b
                LEFT JOIN members m ON m.id = b.added_by_member_id
                WHERE b.id = %s
            """, (winner_book_id,))
            extra = cursor.fetchone()
            winner_info = {
                'book_id': winner_book_id,
                'book_title': winner['title'],
                'author_name': winner['author_name'],
                'member_username': winner['telegram_username'],
                'member_fullname': extra['telegram_fullname'],
                'votes': max_votes,
                'added_at': extra['added_at'].isoformat() if extra['added_at'] else None,
                'cover_url': extra['cover_url'],
                'poll_appearances': extra['poll_appearances'],
            }

        return {'ok': True, 'poll_id': poll_id, 'winner': winner_info, 'tied_books': tied_books, 'total_voters': data.total_voters}


def _book_rows(where: str, params: tuple = (), order: str = 'b.title', limit: int | None = None) -> list[dict]:
    """{id, title, author_name} for the bot's book pickers — the shape all
    its lists of books share. `where`/`order` are literals from this file;
    values go through `params`."""
    with db() as cursor:
        cursor.execute(f'''
            SELECT b.id, b.title, a.name AS author_name
            FROM books b
            LEFT JOIN authors a ON a.id = b.author_id
            WHERE {where}
            ORDER BY {order}
            LIMIT %s
        ''', (*params, limit))
        return cursor.fetchall()


@bot_router.get('/members/{telegram_id}/books')
def bot_get_member_books(telegram_id: int, telegram_username: str | None = None):
    with db() as cursor:
        member_id = resolve_member_id(cursor, telegram_id, telegram_username)
    if member_id is None:
        return []
    return _book_rows("b.added_by_member_id = %s AND b.status = 'to_read'", (member_id,), order='b.added_at DESC')


@bot_router.get('/books/recently-read')
def bot_get_recently_read(n: int = 5):
    return _book_rows(
        "b.status = 'read' AND (b.discussion_url IS NULL OR b.discussion_url = '')",
        order='b.elected_at DESC NULLS LAST', limit=n,
    )


@bot_router.get('/books/without-cover')
def bot_get_books_without_cover():
    return _book_rows("b.status != 'removed' AND (b.cover_url IS NULL OR b.cover_url = '')")


class DiscussionUrlData(BaseModel):
    discussion_url: str

@bot_router.put('/books/{book_id}/discussion_url')
def bot_save_discussion_url(book_id: int, data: DiscussionUrlData):
    discussion_url = data.discussion_url.strip()
    if not discussion_url:
        raise HTTPException(status_code=400, detail='discussion_url is required')
    with db('Не удалось сохранить ссылку') as cursor:
        cursor.execute('UPDATE books SET discussion_url = %s WHERE id = %s RETURNING id', (discussion_url, book_id))
        if cursor.fetchone() is None:
            raise HTTPException(status_code=404, detail='Book not found')
        return {'ok': True}


@bot_router.get('/books/search')
def bot_search_books(q: str):
    """/remove — books in the queue whose whole title matches the query."""
    from rapidfuzz import fuzz
    query = q.lower()
    return [
        b for b in _book_rows("b.status = 'to_read'", order='b.id')
        if fuzz.token_sort_ratio(query, b['title'].lower()) >= TITLE_MATCH_THRESHOLD
    ]


@bot_router.get('/books/lookup')
def bot_lookup_books(q: str):
    """/search — every status, with enough detail for a self-contained answer.
    Unlike /books/search above (strict title match for /remove)."""
    with db() as cursor:
        cursor.execute("""
            SELECT b.id, b.title, a.name AS author_name, b.status, b.added_at, b.elected_at,
                   NULLIF(b.discussion_url, '') AS discussion_url,
                   m.telegram_fullname AS added_by_fullname, m.telegram_username AS added_by_username
            FROM books b
            LEFT JOIN authors a ON a.id = b.author_id
            LEFT JOIN members m ON m.id = b.added_by_member_id
        """)
        books = [
            {**r,
             'added_at': r['added_at'].isoformat() if r['added_at'] else None,
             'elected_at': r['elected_at'].isoformat() if r['elected_at'] else None}
            for r in cursor.fetchall()
        ]
    status_order = {'to_read': 0, 'read': 1, 'removed': 2}
    found = search_books(q, books)
    found.sort(key=lambda b: (status_order.get(b['status'], 3), b['title'].lower()))
    return found


@bot_router.get('/books/{book_id}/covers')
def bot_get_book_covers(book_id: int):
    with db() as cursor:
        cursor.execute('SELECT b.title, a.name FROM books b LEFT JOIN authors a ON b.author_id = a.id WHERE b.id = %s', (book_id,))
        row = cursor.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail='Book not found')
    return find_covers(row['title'], row['name'])


# Caps for the two cover orientations — portrait/square covers (the vast
# majority) are capped by height, landscape ones by width, ratio preserved.
# Never upscales: covers already under the cap are left at their own size.
COVER_MAX_PORTRAIT_HEIGHT = 800
COVER_MAX_LANDSCAPE_WIDTH = 600


def _upload_to_storage(book_id: int, image_bytes: bytes) -> str:
    """Re-encodes the cover to WebP (uniform format regardless of what the
    source — Google Books/LitRes/manual upload — sent) and downsizes it."""
    public_base_url = os.getenv('PUBLIC_API_URL', 'http://localhost:8000').rstrip('/')
    filename = f'{book_id}.webp'

    image = Image.open(BytesIO(image_bytes))
    if image.mode not in ('RGB', 'RGBA'):
        image = image.convert('RGBA' if 'transparency' in image.info or image.mode in ('P', 'LA') else 'RGB')

    width, height = image.size
    if width <= height and height > COVER_MAX_PORTRAIT_HEIGHT:
        new_height = COVER_MAX_PORTRAIT_HEIGHT
        new_width = round(width * (COVER_MAX_PORTRAIT_HEIGHT / height))
        image = image.resize((new_width, new_height), Image.Resampling.LANCZOS)
    elif width > height and width > COVER_MAX_LANDSCAPE_WIDTH:
        new_width = COVER_MAX_LANDSCAPE_WIDTH
        new_height = round(height * (COVER_MAX_LANDSCAPE_WIDTH / width))
        image = image.resize((new_width, new_height), Image.Resampling.LANCZOS)

    image.save(os.path.join(COVERS_DIR, filename), format='WEBP', quality=85)

    return f'{public_base_url}/covers/{filename}'


def _save_cover(book_id: int, image_bytes: bytes) -> dict:
    """Stores the image as the book's cover and points books.cover_url at it.
    Blocking (Pillow + psycopg2) — async callers run it in the threadpool."""
    try:
        stored_url = _upload_to_storage(book_id, image_bytes)
    except Exception:
        raise HTTPException(status_code=502, detail='Не удалось загрузить обложку в хранилище')

    with db('Не удалось сохранить обложку') as cursor:
        cursor.execute('UPDATE books SET cover_url = %s WHERE id = %s RETURNING title', (stored_url, book_id))
        row = cursor.fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail='Book not found')
        return {'ok': True, 'title': row['title']}


@bot_router.put('/books/{book_id}/cover')
async def bot_save_cover_bytes(book_id: int, request: Request):
    image_bytes = await request.body()
    if not image_bytes:
        raise HTTPException(status_code=400, detail='image body is required')
    # off the event loop: resizing a big photo would otherwise stall every other request
    return await run_in_threadpool(_save_cover, book_id, image_bytes)


class CoverRefData(BaseModel):
    source: str  # cover_search.COVER_GOOGLE | COVER_LITRES — as /books/{id}/covers returned it
    ref_id: str

@bot_router.put('/books/{book_id}/cover_ref')
def bot_save_cover_ref(book_id: int, data: CoverRefData):
    """A cover the bot's picker chose from /books/{id}/covers: the api builds
    the image URL from (source, ref_id) itself, fetches and stores it."""
    source_url = cover_url_from_ref(data.source, data.ref_id)
    if not source_url:
        raise HTTPException(status_code=400, detail='unknown cover source')
    try:
        r = httpx.get(source_url, timeout=15, follow_redirects=True)
        r.raise_for_status()
    except Exception:
        raise HTTPException(status_code=502, detail='Не удалось скачать обложку')
    return _save_cover(book_id, r.content)


@bot_router.delete('/books/{book_id}')
def bot_remove_book(book_id: int):
    with db('Не удалось удалить книгу') as cursor:
        cursor.execute(
            "UPDATE books SET status = 'removed' WHERE id = %s AND status = 'to_read' RETURNING id",
            (book_id,),
        )
        return {'found': cursor.fetchone() is not None}


class TelegramUserData(BaseModel):
    telegram_id: int
    telegram_username: str | None = None
    telegram_fullname: str | None = None

class BotAddRecommendationData(BaseModel):
    chat_id: int
    message_id: int
    text: str
    # Telegram MessageEntity dicts as-is (offsets in UTF-16 code units) —
    # the frontend rebuilds links/formatting from them, no HTML stored.
    entities: list[dict] = []
    message_date: datetime
    author: TelegramUserData
    saved_by: TelegramUserData

@bot_router.post('/recommendations')
def bot_add_recommendation(data: BotAddRecommendationData):
    with db('Не удалось сохранить рекомендацию') as cursor:
        author_id = find_or_create_member(
            cursor, data.author.telegram_id, data.author.telegram_username, data.author.telegram_fullname
        )
        saved_by_id = find_or_create_member(
            cursor, data.saved_by.telegram_id, data.saved_by.telegram_username, data.saved_by.telegram_fullname
        )
        cursor.execute('''
            INSERT INTO recommendations
                (chat_id, message_id, author_member_id, saved_by_member_id, text, entities, message_date)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (chat_id, message_id) DO NOTHING
            RETURNING id
        ''', (
            data.chat_id, data.message_id, author_id, saved_by_id,
            data.text, json.dumps(data.entities), data.message_date,
        ))
        return {'created': cursor.fetchone() is not None}


@bot_router.post('/survey/open')
def bot_open_survey():
    """Opens this year's survey (idempotent: a second call keeps the first time)."""
    with db() as cursor:
        survey = _survey(cursor)
        if survey['opened_at'] is not None:
            return {'opened_at': survey['opened_at'].isoformat(), 'already_open': True}
        cursor.execute('UPDATE surveys SET opened_at = now() WHERE year = %s RETURNING opened_at', (survey['year'],))
        return {'opened_at': cursor.fetchone()['opened_at'].isoformat(), 'already_open': False}


@bot_router.post('/survey/finalize')
def bot_finalize_survey():
    with db('Не удалось подвести итоги опроса') as cursor:
        return run_finalize_survey(cursor)


class MeetingData(BaseModel):
    starts_at: datetime
    chat_id: int
    message_id: int


@bot_router.post('/meetings')
def bot_save_meeting(data: MeetingData):
    """A confirmed /meeting announcement (a reschedule is just a newer row)."""
    with db('Не удалось сохранить встречу') as cursor:
        cursor.execute(
            'INSERT INTO meetings (starts_at, chat_id, message_id) VALUES (%s, %s, %s) RETURNING id',
            (data.starts_at, data.chat_id, data.message_id),
        )
        return {'id': cursor.fetchone()['id']}


app.include_router(bot_router)


@app.get('/api/meetings/next')
def get_next_meeting(current_user: dict = Depends(get_current_user)):
    """The upcoming meeting from the bot's last /meeting announcement, or
    null. Members only: it carries the club's Zoom link."""
    with db() as cursor:
        cursor.execute('SELECT starts_at, chat_id, message_id FROM meetings ORDER BY id DESC LIMIT 1')
        latest = cursor.fetchone()
    message_url = telegram_message_url(latest['chat_id'], latest['message_id']) if latest else None
    return {'meeting': upcoming_meeting(latest, datetime.now(timezone.utc), os.getenv('MEETING_ZOOM_URL'), message_url)}


@app.get('/api/club-status')
def get_club_status():
    """The current book (most recently elected) and what the club is doing
    now — see club.py. The one source for the bot and the dashboard."""
    with db() as cursor:
        cursor.execute("""
            SELECT b.id, b.title, b.author_id, a.name AS author_name, b.elected_at, b.elected_poll_id
            FROM books b
            LEFT JOIN authors a ON a.id = b.author_id
            WHERE b.status = 'read' AND b.elected_at IS NOT NULL
            ORDER BY b.elected_at DESC, b.elected_poll_id DESC NULLS LAST, b.id DESC
            LIMIT 1
        """)
        current = cursor.fetchone()
        cursor.execute('SELECT id, date, winner_book_id FROM polls')
        polls = cursor.fetchall()

    if current:
        current = {**current, 'elected_at': current['elected_at'].isoformat()}
    return {'current_book': current, 'state': club_state(current, polls, date.today())}


@app.get('/api/authors')
def get_authors():
    return get_data('authors')

@app.get('/api/polls')
def get_polls():
    return get_data('polls')

@app.get('/api/poll-votes')
def get_poll_votes():
    return get_data('poll_votes')


@app.get('/api/award-votes')
def get_award_votes():
    return get_data('award_votes')

@app.get('/api/award-events')
def get_award_events():
    # avg_books_read: mean of the survey's "сколько книг прочитали" answers for
    # that year, null where the year has no stored answers (2023). award_events
    # rows exist only for finalized years, so this never leaks an open survey.
    with db() as cursor:
        cursor.execute('''
            SELECT e.year, e.total_voters,
                   (SELECT round(avg(r.books_read_count), 1)::float
                    FROM survey_responses r
                    WHERE r.year = e.year AND r.books_read_count IS NOT NULL) AS avg_books_read
            FROM award_events e
            ORDER BY e.year
        ''')
        return cursor.fetchall()


# --- Protected endpoints ---

@app.get('/api/members')
def get_members(current_user: dict = Depends(get_current_user)):
    return get_data('members')


@app.get('/api/recommendations')
def get_recommendations(current_user: dict = Depends(get_current_user)):
    with db() as cursor:
        cursor.execute('''
            SELECT id, chat_id, message_id, author_member_id, saved_by_member_id,
                   text, entities, message_date, created_at
            FROM recommendations
            ORDER BY message_date DESC
        ''')
        rows = cursor.fetchall()
    return [
        {
            'id': r['id'],
            'message_url': telegram_message_url(r['chat_id'], r['message_id']),
            'author_member_id': r['author_member_id'],
            'saved_by_member_id': r['saved_by_member_id'],
            'text': r['text'],
            'entities': r['entities'],
            'message_date': r['message_date'].isoformat(),
            'created_at': r['created_at'].isoformat(),
        }
        for r in rows
    ]


# --- Survey ("Книга года") ---

def require_member(cursor, current_user: dict) -> int:
    """Returns the member_id behind the current session (see
    resolve_current_member_id), or raises 403 if it doesn't resolve to a
    club member — covers both Telegram sessions and the password-login
    fallback, matched live by username against members.telegram_username."""
    member_id = resolve_current_member_id(cursor, current_user)
    if member_id is None:
        raise HTTPException(status_code=403, detail='Опрос доступен только участникам клуба')
    return member_id


@app.get('/api/survey/meta')
def get_survey_meta():
    with db() as cursor:
        survey = _survey(cursor)
        cursor.execute('SELECT COUNT(*) AS n FROM survey_candidates WHERE year = %s', (survey['year'],))
        candidate_count = cursor.fetchone()['n']
    opened_at = survey['opened_at']
    return {
        'year': survey['year'],
        'deadline': survey['deadline'].isoformat(),
        'candidate_count': candidate_count,
        # null until /survey_start — the site shows a "coming soon" stub instead of the survey
        'opened_at': opened_at.isoformat() if opened_at else None,
        'is_closed': survey_is_closed(survey),
    }


@app.get('/api/survey/candidates')
def get_survey_candidates():
    with db() as cursor:
        survey = _survey(cursor)
        # the list itself stays private until the survey opens
        if survey['opened_at'] is None:
            return []
        cursor.execute(
            'SELECT b.* FROM survey_candidates sc JOIN books b ON b.id = sc.book_id WHERE sc.year = %s ORDER BY b.id',
            (survey['year'],),
        )
        return cursor.fetchall()


@app.get('/api/survey/response')
def get_survey_response(current_user: dict = Depends(get_current_user)):
    with db() as cursor:
        member_id = require_member(cursor, current_user)
        cursor.execute(
            'SELECT id, books_read_count, open_text, updated_at FROM survey_responses WHERE year = %s AND member_id = %s',
            (_survey(cursor)['year'], member_id),
        )
        response = cursor.fetchone()
        if not response:
            return {'favorite_book_ids': [], 'least_favorite_book_ids': [], 'books_read_count': None, 'open_text': None,
                    'updated_at': None}
        cursor.execute('SELECT book_id, kind FROM survey_response_books WHERE response_id = %s', (response['id'],))
        picks = cursor.fetchall()
    return {
        'favorite_book_ids': [p['book_id'] for p in picks if p['kind'] == 'favorite'],
        'least_favorite_book_ids': [p['book_id'] for p in picks if p['kind'] != 'favorite'],
        'books_read_count': response['books_read_count'],
        'open_text': response['open_text'],
        # when the member last saved it — the page says "you've already answered"
        'updated_at': response['updated_at'].isoformat(),
    }


class SurveyResponseData(BaseModel):
    favorite_book_ids: list[int]
    least_favorite_book_ids: list[int]
    books_read_count: int | None = None
    open_text: str | None = None

@app.put('/api/survey/response')
def put_survey_response(data: SurveyResponseData, current_user: dict = Depends(get_current_user)):
    favorite_ids = dedup_book_ids(data.favorite_book_ids)
    least_favorite_ids = dedup_book_ids(data.least_favorite_book_ids)

    with db('Не удалось сохранить ответ') as cursor:
        survey = _survey(cursor)
        if survey_is_closed(survey):
            raise HTTPException(status_code=403, detail='Приём ответов уже закрыт')
        if survey['opened_at'] is None:
            raise HTTPException(status_code=403, detail='Опрос ещё не открыт')
        year = survey['year']
        member_id = require_member(cursor, current_user)
        cursor.execute('SELECT book_id FROM survey_candidates WHERE year = %s', (year,))
        candidate_ids = {r['book_id'] for r in cursor.fetchall()}
        if not set(favorite_ids) | set(least_favorite_ids) <= candidate_ids:
            raise HTTPException(status_code=400, detail='Среди выбранных книг есть те, что не участвуют в премии')

        if data.books_read_count is not None and not (0 <= data.books_read_count <= len(candidate_ids)):
            raise HTTPException(status_code=400, detail='Некорректное число прочитанных книг')

        cursor.execute(
            '''
            INSERT INTO survey_responses (year, member_id, books_read_count, open_text, updated_at)
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (year, member_id)
            DO UPDATE SET books_read_count = EXCLUDED.books_read_count, open_text = EXCLUDED.open_text, updated_at = now()
            RETURNING id
            ''',
            (year, member_id, data.books_read_count, data.open_text),
        )
        response_id = cursor.fetchone()['id']

        cursor.execute('DELETE FROM survey_response_books WHERE response_id = %s', (response_id,))
        for kind, book_ids in (('favorite', favorite_ids), ('least_favorite', least_favorite_ids)):
            for book_id in book_ids:
                cursor.execute(
                    'INSERT INTO survey_response_books (response_id, book_id, kind) VALUES (%s, %s, %s)',
                    (response_id, book_id, kind),
                )
        return {'ok': True}


@app.get('/api/survey/open-texts')
def get_survey_open_texts(year: int | None = None):
    # Any past year's texts are public; the current year's only once the survey has closed
    with db() as cursor:
        survey = _survey(cursor)
        year = year or survey['year']
        if year > survey['year'] or (year == survey['year'] and not survey_is_closed(survey)):
            return []
        cursor.execute(
            "SELECT open_text FROM survey_responses WHERE year = %s AND open_text IS NOT NULL AND open_text != ''",
            (year,),
        )
        return [r['open_text'] for r in cursor.fetchall()]


# Second round: only ever for "Книга года" (the anti-award never has one —
# tied anti-books share the place), so at most one per year.
@app.get('/api/survey/tiebreak')
def get_survey_tiebreak():
    with db() as cursor:
        cursor.execute('SELECT id, deadline, resolved FROM survey_tiebreaks WHERE year = %s', (_survey(cursor)['year'],))
        tiebreak = cursor.fetchone()
        if not tiebreak:
            return None
        cursor.execute('SELECT book_id FROM survey_tiebreak_candidates WHERE tiebreak_id = %s', (tiebreak['id'],))
        return {
            'deadline': tiebreak['deadline'].isoformat(),
            'candidate_book_ids': [r['book_id'] for r in cursor.fetchall()],
            'resolved': tiebreak['resolved'],
        }


@app.get('/api/survey/tiebreak/vote')
def get_tiebreak_vote(current_user: dict = Depends(get_current_user)):
    with db() as cursor:
        member_id = require_member(cursor, current_user)
        cursor.execute(
            '''
            SELECT tv.book_id
            FROM survey_tiebreak_votes tv
            JOIN survey_tiebreaks tb ON tb.id = tv.tiebreak_id
            WHERE tb.year = %s AND tv.member_id = %s
            ''',
            (_survey(cursor)['year'], member_id),
        )
        row = cursor.fetchone()
    return {'book_id': row['book_id'] if row else None}


class TiebreakVoteData(BaseModel):
    book_id: int

@app.put('/api/survey/tiebreak/vote')
def put_tiebreak_vote(data: TiebreakVoteData, current_user: dict = Depends(get_current_user)):
    with db('Не удалось сохранить голос') as cursor:
        member_id = require_member(cursor, current_user)
        cursor.execute('SELECT id, deadline FROM survey_tiebreaks WHERE year = %s', (_survey(cursor)['year'],))
        tiebreak = cursor.fetchone()
        if not tiebreak:
            raise HTTPException(status_code=404, detail='Тай-брейк не найден')

        if datetime.now(timezone.utc) > tiebreak['deadline']:
            raise HTTPException(status_code=403, detail='Приём голосов второго тура уже закрыт')

        cursor.execute(
            'SELECT 1 FROM survey_tiebreak_candidates WHERE tiebreak_id = %s AND book_id = %s',
            (tiebreak['id'], data.book_id),
        )
        if not cursor.fetchone():
            raise HTTPException(status_code=400, detail='Эта книга не участвует во втором туре')

        cursor.execute(
            '''
            INSERT INTO survey_tiebreak_votes (tiebreak_id, member_id, book_id, updated_at)
            VALUES (%s, %s, %s, now())
            ON CONFLICT (tiebreak_id, member_id)
            DO UPDATE SET book_id = EXCLUDED.book_id, updated_at = now()
            ''',
            (tiebreak['id'], member_id, data.book_id),
        )
        return {'ok': True}


# --- Auth ---

def _session(user_id: int, name: str, auth_method: str, member_id: int | None) -> dict:
    """What both logins return: a JWT plus who it belongs to."""
    return {
        'access_token': create_access_token(user_id, name, auth_method), 'token_type': 'bearer',
        'user_id': user_id, 'name': name, 'member_id': member_id,
    }


class LoginData(BaseModel):
    username: str
    password: str

@app.post('/api/auth/login')
def login(data: LoginData):
    with db() as cursor:
        cursor.execute(
            'SELECT id, username FROM users WHERE username = %s AND password_hash = %s',
            (data.username, hash_password(data.password))
        )
        user = cursor.fetchone()
        if not user:
            raise HTTPException(status_code=401, detail='Неверный логин или пароль')
        member_id = member_id_by_username(cursor, user['username'])
    return _session(user['id'], user['username'], 'password', member_id)


class TelegramLoginData(BaseModel):
    id: int
    first_name: str | None = None
    last_name: str | None = None
    username: str | None = None
    photo_url: str | None = None
    auth_date: int
    hash: str

@app.post('/api/auth/telegram-login')
def telegram_login(data: TelegramLoginData):
    bot_token = os.getenv('BOT_TOKEN', '')
    chat_id = os.getenv('TELEGRAM_CHAT_ID', '')
    if not bot_token or not chat_id:
        raise HTTPException(status_code=500, detail='Вход через Telegram не настроен')

    if not verify_telegram_auth(data.model_dump(exclude_none=True), bot_token):
        raise HTTPException(status_code=401, detail='Недействительные данные Telegram')

    if not is_chat_member(data.id, chat_id, bot_token):
        raise HTTPException(status_code=403, detail='Вы не состоите в чате клуба')

    fullname = ' '.join(part for part in (data.first_name, data.last_name) if part) or None
    display_name = data.username or fullname or str(data.id)

    with db('Не удалось выполнить вход') as cursor:
        member_id = find_or_create_member(cursor, data.id, data.username, fullname)
    print(f'[telegram-login] member_id={member_id} telegram_id={data.id} username={data.username}')
    return _session(member_id, display_name, 'telegram', member_id)


@app.get('/api/auth/me')
def get_me(current_user: dict = Depends(get_current_user)):
    with db() as cursor:
        member_id = resolve_current_member_id(cursor, current_user)
    return {
        'user_id': current_user['user_id'],
        'name': current_user['name'],
        'auth_method': current_user['auth_method'],
        'member_id': member_id,
    }


class UpdateAccountData(BaseModel):
    current_password: str
    new_username: str | None = None
    new_password: str | None = None

@app.put('/api/auth/me')
def update_account(data: UpdateAccountData, current_user: dict = Depends(get_current_user)):
    if current_user['auth_method'] != 'password':
        raise HTTPException(status_code=400, detail='Смена пароля недоступна для входа через Telegram')

    with db('Не удалось обновить данные') as cursor:
        cursor.execute(
            'SELECT id FROM users WHERE id = %s AND password_hash = %s',
            (current_user['user_id'], hash_password(data.current_password))
        )
        if not cursor.fetchone():
            raise HTTPException(status_code=401, detail='Неверный пароль')

        updates = {}
        if data.new_username:
            updates['username'] = data.new_username
        if data.new_password:
            updates['password_hash'] = hash_password(data.new_password)
        if updates:
            assignments = ', '.join(f'{column} = %s' for column in updates)
            cursor.execute(f'UPDATE users SET {assignments} WHERE id = %s', [*updates.values(), current_user['user_id']])

        cursor.execute('SELECT id, username FROM users WHERE id = %s', (current_user['user_id'],))
        updated = cursor.fetchone()
        member_id = member_id_by_username(cursor, updated['username'])
        return {'ok': True, 'user_id': updated['id'], 'name': updated['username'], 'member_id': member_id}
