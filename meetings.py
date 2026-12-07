"""The next club meeting, as the bot's /meeting last announced it.

The bot posts each confirmed announcement to POST /api/bot/meetings; the
latest row is the current plan (a reschedule simply adds a newer one), and
it counts as upcoming only while its start is still ahead."""
from datetime import datetime


def upcoming_meeting(latest: dict | None, now: datetime, zoom_url: str | None,
                     message_url: str | None) -> dict | None:
    """The app's meeting row from the latest announcement, or None when there
    is none or it has already started."""
    if latest is None or latest['starts_at'] <= now:
        return None
    return {
        'starts_at': latest['starts_at'].isoformat(),
        'zoom_url': zoom_url or None,
        'announcement_url': message_url,
    }
