from datetime import datetime, timedelta, timezone

from meetings import upcoming_meeting

NOW = datetime(2026, 12, 7, 18, 0, tzinfo=timezone.utc)
ZOOM = 'https://zoom.example/j/1'
LINK = 'https://t.me/c/1562235079/555'


def row(hours: float) -> dict:
    return {'starts_at': NOW + timedelta(hours=hours)}


class TestUpcomingMeeting:
    def test_none_without_announcement(self):
        assert upcoming_meeting(None, NOW, ZOOM, None) is None

    def test_future_meeting(self):
        got = upcoming_meeting(row(26), NOW, ZOOM, LINK)
        assert got == {'starts_at': (NOW + timedelta(hours=26)).isoformat(), 'zoom_url': ZOOM, 'announcement_url': LINK}

    def test_started_or_past_meeting_is_gone(self):
        assert upcoming_meeting(row(0), NOW, ZOOM, LINK) is None
        assert upcoming_meeting(row(-3), NOW, ZOOM, LINK) is None

    def test_empty_zoom_setting_becomes_none(self):
        assert upcoming_meeting(row(1), NOW, '', LINK)['zoom_url'] is None
