import re

from rapidfuzz import process, fuzz


def dedup_book_ids(book_ids: list[int]) -> list[int]:
    """Remove duplicate book ids preserving original order."""
    return list(dict.fromkeys(book_ids))

TITLE_MATCH_THRESHOLD = 90
AUTHOR_MATCH_THRESHOLD = 93


def fuzzy_find(query: str, choices: list[str], threshold: int = TITLE_MATCH_THRESHOLD) -> str | None:
    result = process.extractOne(query, choices, scorer=fuzz.token_sort_ratio, score_cutoff=threshold)
    return result[0] if result else None


def find_match(query: str, choices: list[str], threshold: int = TITLE_MATCH_THRESHOLD) -> str | None:
    """Exact match (case-insensitive) first, then fuzzy."""
    lower = query.lower()
    exact = next((c for c in choices if c.lower() == lower), None)
    return exact if exact else fuzzy_find(query, choices, threshold)


# ─── /search ─────────────────────────────────────────────────────────────────
#
# Separate from find_match above: that one answers "is this exact book
# already in the list?" (strict, whole-title), this one answers "what could
# the user mean?" — per-word, over title + author, tolerant to Russian
# inflection ("паланика") and typos ("поланик").

SEARCH_WORD_THRESHOLD = 80
_SEARCH_MIN_STEM = 4
_WORD_RE = re.compile(r'\w+')


def _normalize(s: str) -> str:
    return s.lower().replace('ё', 'е')


def _word_matches(token: str, words: list[str]) -> bool:
    # Crude stemming: drop up to 3 trailing chars (a case ending), but never
    # below _SEARCH_MIN_STEM so short tokens don't turn into 2-letter prefixes.
    stem = token[:max(_SEARCH_MIN_STEM, len(token) - 3)]
    return any(
        w.startswith(stem) or fuzz.ratio(token, w) >= SEARCH_WORD_THRESHOLD
        for w in words
    )


def search_books(query: str, books: list[dict]) -> list[dict]:
    """Books whose title/author contain every word of the query.

    Substring hits win outright; the fuzzy per-word pass only runs when
    there are none, so a precise query never gets diluted by near-misses.
    """
    tokens = _WORD_RE.findall(_normalize(query))
    if not tokens:
        return []

    haystacks = [
        _normalize(f'{b["title"]} {b.get("author_name") or ""}')
        for b in books
    ]

    exact = [b for b, h in zip(books, haystacks) if all(t in h for t in tokens)]
    if exact:
        return exact

    return [
        b for b, h in zip(books, haystacks)
        if all(_word_matches(t, _WORD_RE.findall(h)) for t in tokens)
    ]
