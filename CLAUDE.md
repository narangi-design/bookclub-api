# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

REST API for a book club (FastAPI, run via uvicorn in Docker on a private VPS). Stores data in a self-hosted PostgreSQL instance (see the root `docker-compose.yml`'s `postgres` service and `db/init.sql` — migrated off Supabase) and book cover images on local disk, served by this app under `/covers` (see `COVERS_DIR`/`PUBLIC_API_URL`, and the `covers_data` volume in `docker-compose.yml`). All club content (book titles, member names, bot-facing error messages) is in Russian — keep new user-facing strings in Russian too.

Part of a 3-repo project: this API, a Telegram bot (`bookclub-chatbot`) that drives all bot-facing endpoints, and a web dashboard (`bookclub-frontend`) that reads the public endpoints.

## Commands

```bash
# tests: deps aren't installed on the VPS host and pytest isn't in the image, so run
# from the parent dir in a throwaway container (see root ../CLAUDE.md); append a
# file or node id to the pytest call for a single test
docker run --rm -u root -e PYTHONDONTWRITEBYTECODE=1 -v "$PWD/bookclub-api:/app" --entrypoint sh bookclub-api -c "pip install -q pytest==9.0.3; python -m pytest -q -p no:cacheprovider"

# prod (this VPS — see the root ../CLAUDE.md), run from the parent dir:
docker compose build api && docker compose up -d api
docker compose exec api python finalize_survey.py         # one-off scripts run inside the container
```

No lint/format tooling is configured in this repo.

Env vars (in prod they come from the root `../.env` via `docker-compose.yml`, which builds `DATABASE_URL` pointing at the `postgres` service):
```
DATABASE_URL=
JWT_SECRET_KEY=
BOT_SECRET=
BOT_TOKEN=              # same Telegram bot token as bookclub-chatbot — used to verify Login Widget payloads and call getChatMember
TELEGRAM_CHAT_ID=       # optional — the club's group chat id; unset means Telegram login is disabled and only password login works
GOOGLE_BOOKS_API_KEY=
ALLOWED_ORIGINS=http://localhost:5173
COVERS_DIR=             # optional, defaults to ./covers
PUBLIC_API_URL=         # optional, defaults to http://localhost:8000 — must be the browser-reachable API URL, used to build absolute cover_url values
API_URL=                # only used by cover_search.py's dev CLI
```

## Architecture

Flat modules, no package structure:

- **main.py** — the entire route surface. One `FastAPI()` app plus one `APIRouter(prefix='/api/bot', dependencies=[Depends(verify_bot_secret)])` mounted into it. Deployed via Docker on a VPS, served directly by uvicorn (`CMD ["uvicorn", "main:app", ...]` in the Dockerfile) — no serverless adapter involved.
- **db.py** — `db(error=None)`: the one way into Postgres, a context manager — a fresh `psycopg2` connection per block (no pooling), rows as dicts (`RealDictCursor`), commit when the block ends, rollback on any exception; an `HTTPException` raised inside passes through, anything else becomes a 500 with `error` (or propagates as is when `error` is None). `get_data(table_name)` is a generic `SELECT *` for the simple public list endpoints. `get_connection()` (tuple rows, own transaction) is left only for `import_survey_year.py`'s `--dry-run` rollback.
- **auth.py** — JWT auth for the dashboard's protected endpoints (`get_current_user` dependency, `HTTPBearer`). Passwords are SHA-256 (unsalted) via `hash_password`, not bcrypt — this is existing behavior, don't "fix" it as a drive-by.
- **matching.py** — rapidfuzz-based fuzzy matching (`find_match`: exact case-insensitive match first, then `fuzzy_find` via `token_sort_ratio`). `TITLE_MATCH_THRESHOLD` (90) and `AUTHOR_MATCH_THRESHOLD` (93) are deliberately different — see `test_matching.py`'s Сорокин/Серкин tests for why the author threshold is tuned tighter (a lower threshold would confuse two distinct real author names that score ~90% similar).
- **club.py** — pure helpers behind `GET /api/club-status`: the club's state (`reading` | `choosing` | `unknown`) next to the current book (most recently elected: latest `elected_at`, ties by the later poll). The one definition — the bot's welcome and `/meeting` and the dashboard all read this endpoint rather than recomputing it. Tested in `test_club.py`.
- **meetings.py** — `upcoming_meeting`, the pure helper behind `GET /api/meetings/next` (JWT, members only — it carries `MEETING_ZOOM_URL`): the latest row of `meetings` (one per confirmed `/meeting` announcement, saved by the bot via `POST /api/bot/meetings`; a reschedule is a newer row) while its `starts_at` is still ahead, else null. Tested in `test_meetings.py`.
- **survey.py** — the Book of the Year survey's settings and pure helpers (tallying, discussion-year heuristic), unit-tested in `test_survey.py`. The year and its deadlines live in the DB, not in code: one `surveys` row per year (`deadline`, `tiebreak_deadline` — 23:59 Moscow time — and `opened_at`), and the latest year is the current one; `current_survey(cursor)` reads it (main.py wraps it in `_survey`, 404 before any row), `survey_is_closed(survey)` checks it. main.py and the survey scripts all go through these — no script imports main.py.
- **One-off scripts** (run by hand, see each docstring): `prepare_survey_candidates.py <year> [--deadline YYYY-MM-DD] [--tiebreak YYYY-MM-DD]` (before the survey opens — makes the year's `surveys` row, by default 8/10 January of the next year, and its draft `survey_candidates`; re-run to move the dates), `finalize_survey.py` — closes the award one step per run, whichever step the year is at: count the answers after the deadline (opening the «Книга года» second round on a tie — the anti-award never has one), then, once the second round's deadline passes, count it and set the winner; see its docstring for the statuses. Its `run_finalize_survey` core is also behind `POST /api/bot/survey/finalize`, the bot's `/finalize` — one command for both stages. The year's survey is closed until opened: `surveys.opened_at` (set by `POST /api/bot/survey/open`, the bot's `/survey_start`) — before that `/api/survey/candidates` returns `[]`, `PUT /api/survey/response` is 403 and `/api/survey/meta`'s `opened_at` is null.
- **cover_search.py** — cover lookup: tries Google Books first, falls back to LitRes (public JSON search API `api.litres.ru/foundation/api/search`, no auth) only if Google returns nothing. Also has a `python cover_search.py <book_id>` dev CLI that hits a running API (`API_URL`) to look up a book and print candidate covers.

### Two audiences, two auth schemes, in one app

- **Public endpoints** (`GET /api/books`, `/authors`, `/club-status`, `/polls`, `/poll-votes`, `/award-votes`, `/award-events`, and the survey's `/api/survey/meta`, `/candidates`, `/open-texts`, `/tiebreak`) — no auth, read-only (the plain list ones are thin wrappers over `get_data()`).
- **Auth endpoints** — `POST /api/auth/login` (password, fallback) and `POST /api/auth/telegram-login` (Telegram login, gated on `getChatMember` in `TELEGRAM_CHAT_ID`), both issuing the same JWT.
- **Protected endpoints** (`GET/PUT /api/auth/me`, `GET /api/meetings/next`, `GET /api/members`, `GET /api/recommendations`, `GET/PUT /api/survey/response`, `GET/PUT /api/survey/tiebreak/vote`) — JWT bearer auth via `get_current_user`, used by the dashboard's logged-in views. The survey ones additionally require a resolved `member_id`.
- **Bot endpoints** (`/api/bot/...`) — shared-secret auth via the `x-bot-secret` header (`verify_bot_secret`, checked with `hmac.compare_digest`), called only by the Telegram bot. This is where almost all the write logic and business rules live.

### Member identity resolution

Members are matched primarily by `telegram_id`, falling back to `telegram_username` with an id backfill (`resolve_member_id` in main.py). Every username lookup — the bot's and the site's password login (`resolve_current_member_id`) — goes through `member_id_by_username`, case-insensitive like Telegram usernames themselves. This exists because a member's Telegram id isn't always known/stable at first contact but their username is.

### Poll candidate weighting (`GET /api/bot/poll-candidates`)

Weighted random sampling without replacement, favoring books that have waited longest / been in the fewest polls / been out of a poll the longest. See the `calc_weight` docstring-comment block in `main.py` for the exact formula; `POLL_RECENCY_BOOST = 90` (days) exists so a book that has never been in a poll doesn't get a near-zero weight from `days_since_poll = 0`.

### Poll lifecycle: first round → optional second round → results

- `POST /api/bot/polls` creates a poll row and its `poll_book_options` (deduped via `dedup_book_ids`, which preserves first-seen order).
- `POST /api/bot/polls/results` is idempotent — it checks whether `poll_votes` already exist for the poll before inserting, so it's safe to call for both the first round and a `parent_poll_id`-linked second round without double-counting.
- On a decisive (non-tied) result, the winner is written to `polls.winner_book_id` on *both* the poll and its `parent_poll_id` (if any) — the frontend reads the winner off the child poll when one exists, so this keeps both rows consistent without a join. The book itself is flipped to `status = 'read'` with `elected_poll_id`/`elected_at` set.
- `poll_appearances` in the winner payload only counts rows where `parent_poll_id IS NULL`, i.e. first-round appearances — a second-round rerun of the same book shouldn't inflate its appearance count.
- A tie (multiple books sharing max votes) returns `tied_books` instead of a winner and leaves `books.status` untouched, so the bot can re-run a second-round poll.

### Book nomination flow (`POST /api/bot/books`)

Sequential steps, each doing its own fuzzy-match/create-or-reuse: (1) reject if title fuzzy-matches an existing non-removed book, (2) find-or-create the author, (3) find-or-create the member, (4) if a book with a fuzzy-matching title was previously `removed`, restore it in place rather than inserting a new row (preserves history/covers), else insert fresh.

### Cover handling

Covers are always downloaded and re-saved to local disk (`_upload_to_storage` in main.py, `COVERS_DIR`, filename `{book_id}.webp`) rather than storing the external Google Books/LitRes URL directly — this avoids broken images if those providers change/expire URLs. Two ways in: `PUT /books/{id}/cover_ref` (the bot passes the `{source, ref_id}` a `/books/{id}/covers` result carried; the api rebuilds the URL with `cover_search.cover_url_from_ref`, fetches and re-saves it) and `PUT /books/{id}/cover` (raw image bytes in the request body, e.g. a manual upload). Both end in `_save_cover` (store + `books.cover_url`); the async bytes endpoint runs it in the threadpool so Pillow doesn't stall the event loop. Saved files are served back out at `PUBLIC_API_URL/covers/{filename}` via a `StaticFiles` mount — same process, no separate storage service.

`_upload_to_storage` also normalizes every cover with Pillow: re-encoded to WebP regardless of source format, then downsized (never upscaled) preserving aspect ratio — portrait/square covers (the vast majority) capped at `COVER_MAX_PORTRAIT_HEIGHT` (800px tall), landscape ones capped at `COVER_MAX_LANDSCAPE_WIDTH` (600px wide).

## Notes for changes

- DB access is raw SQL through `with db(...) as cursor:` — no ORM, no pooling. Reads: `with db() as cursor:`. Writes pass the Russian failure message: `with db('Не удалось …') as cursor:` and just `raise HTTPException(...)` for intended 4xx inside the block. Rows are dicts — use column names (alias computed columns: `COUNT(*) AS n`), never `row[0]`.
- The bot's lists of books (`{id, title, author_name}`) go through `_book_rows(where, params, order, limit)`.
- Schema lives in the root `../db/init.sql`, which only runs on an empty DB volume — a new table/column must also be applied to the live DB by hand (see root CLAUDE.md).
- Tests (`test_matching.py`, `test_polls.py`, `test_survey.py`, `test_club.py`, `test_meetings.py`, `test_finalize.py`) cover only pure functions (plus `run_finalize_survey`'s steps against a mock cursor) — there's no DB fixture/mocking setup for testing the route handlers themselves. For a refactor of main.py, check route behaviour against a throwaway Postgres restored from a `database_backup/dumps/` dump (FastAPI `TestClient`, before vs after).
