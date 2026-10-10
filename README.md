# bookclub-api

REST API for a book club. Stores data in a self-hosted PostgreSQL instance and book cover images on local disk, served by this app under `/covers`.

Part of the [Book Club](https://github.com/stars/narangi-design/lists/book-club) project — also includes a [Telegram Bot](https://github.com/narangi-design/bookclub-chatbot) that uses this API for all bot commands, and a [Web Dashboard](https://github.com/narangi-design/bookclub-frontend) that reads club data through the public endpoints.

> All club content (book titles, member names, bot messages) is in Russian.

---

## Stack

- **FastAPI 0.135** + **uvicorn** — API framework, run in Docker on a private VPS
- **psycopg2** — PostgreSQL connection
- **httpx** — cover image downloading
- **rapidfuzz** — fuzzy title and author matching
- **python-jose** — JWT auth
- **beautifulsoup4** — LitRes cover scraping

---

## Endpoints

### Public (for the frontend)

| Method | Path | Description |
|---|---|---|
| GET | `/api/books` | All books |
| GET | `/api/authors` | All authors |
| GET | `/api/polls` | All polls |
| GET | `/api/poll-votes` | All votes |
| GET | `/api/members` | All members (auth) |
| GET | `/api/recommendations` | Saved chat recommendations (auth) |
| GET | `/api/survey/meta`, `/candidates`, `/open-texts`, `/tiebreaks` | Book of the Year survey: status, candidates, results |
| GET/PUT | `/api/survey/response`, `/api/survey/tiebreaks/{category}/vote` | Own survey answers / tiebreak vote (auth) |
| GET | `/api/award-votes` | Award votes |
| GET | `/api/award-events` | Award events |
| POST | `/api/auth/login` | Log in with password (fallback) |
| POST | `/api/auth/telegram-login` | Log in with Telegram (club chat members only) |
| GET | `/api/auth/me` | Current user |
| PUT | `/api/auth/me` | Update profile |

### Bot endpoints (`/api/bot/...`, require `x-bot-secret` header)

| Method | Path | Description |
|---|---|---|
| GET | `/poll-candidates` | Weighted random sample of books for a poll |
| POST | `/books` | Add a book nomination |
| DELETE | `/books/{id}` | Remove a nomination |
| GET | `/books/search` | Search nominations by title |
| GET | `/books/lookup` | Search all books (any status) for `/search` |
| PUT | `/books/{id}/cover` | Upload cover image bytes |
| GET | `/books/without-cover` | Books missing a cover image |
| GET | `/books/recently-read` | Recently read books without a discussion recording |
| PUT | `/books/{id}/cover_url` | Save chosen cover URL |
| PUT | `/books/{id}/discussion_url` | Save discussion recording link |
| GET | `/books/{id}/covers` | Find cover options via Google Books and LitRes |
| GET | `/members/{telegram_id}/books` | A member's nominations |
| POST | `/polls` | Create a poll record |
| POST | `/polls/results` | Save poll results, detect winner or tie |
| POST | `/recommendations` | Save a chat message as a recommendation |
| POST | `/survey/finalize` | Tally the Book of the Year survey |

---

## Getting started

In production the API runs as the `api` service of the project's `docker compose` stack on a VPS, next to a `postgres` service.

**Local prerequisites:** Python 3.11+

```bash
pip install -r requirements.txt
uvicorn main:app --reload
```

Env vars:
```
DATABASE_URL=
BOT_SECRET=
JWT_SECRET_KEY=
BOT_TOKEN=              # same bot as bookclub-chatbot, for Telegram login
TELEGRAM_CHAT_ID=       # optional — unset disables Telegram login
GOOGLE_BOOKS_API_KEY=
ALLOWED_ORIGINS=http://localhost:5173
COVERS_DIR=             # optional, defaults to ./covers
PUBLIC_API_URL=         # optional, defaults to http://localhost:8000
```

### Tests

```bash
pip install -r requirements-dev.txt
pytest
```

---

## Technical decisions

### Poll candidate sampling
Candidates are drawn with weighted random sampling — books that haven't appeared in a poll recently get a higher weight. A constant boost (`POLL_RECENCY_BOOST = 90` days) is added so books that have never been in a poll still get a meaningful weight rather than collapsing to zero.

### Idempotent poll results
`POST /polls/results` checks whether votes for a poll are already stored before inserting. This makes it safe to call from both `/results` and `/second_round` without duplicating data.

### Tie detection and winner backfill
When a second-round poll is saved, its winner is backfilled to the parent (first-round) poll's `winner_book_id`. The frontend reads the winner from the child poll if it exists, so this keeps both records consistent without a join.

### Fuzzy title and author matching
When adding a book, titles are matched against existing books with rapidfuzz to catch near-duplicates before inserting. Author names go through the same matching to avoid creating duplicate author records.

### Cover storage
Covers are downloaded and re-saved to local disk (served back out under `/covers`) rather than storing external URLs. This avoids broken images if Google Books or LitRes change their URLs. Every cover is also normalized with Pillow: converted to WebP and downsized (aspect ratio preserved, never upscaled) — 800px max height for portrait/square covers, 600px max width for landscape ones.

---

## Future improvements

- Endpoints for automated weekly rubric posts (e.g. via a system cron job on the VPS)
- Store discussion recording duration alongside the URL

---

## File structure

```
main.py         # All endpoints
auth.py         # JWT auth
db.py           # DB connection
matching.py     # Fuzzy string matching
survey.py       # Book of the Year survey helpers
finalize_survey.py, close_tiebreak.py, prepare_survey_candidates.py  # one-off survey scripts
cover_search.py # Cover lookup via Google Books and LitRes
```
