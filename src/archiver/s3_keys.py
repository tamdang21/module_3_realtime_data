from datetime import datetime, timezone
from typing import Optional


def _parse_utc_date(event_time: Optional[str]) -> Optional[str]:
    """Parse ISO-8601 string to UTC date 'YYYY-MM-DD'. Return None if missing/invalid."""
    if not event_time or not isinstance(event_time, str):
        return None
    text = event_time.strip()
    if not text:
        return None
    # datetime.fromisoformat (Python < 3.11) không hiểu hậu tố 'Z'
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)  # không có timezone -> coi là UTC
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%d")


def build_s3_key(
    topic: str,
    partition: int,
    offset: int,
    event_time: Optional[str] = None,
) -> str:
    """Builds deterministic S3 object key according to data contract:

    raw/topic=<topic>/dt=<UTC-event-date>/partition=<partition>/offset=<zero-padded-offset>.json
    If event_time is missing or invalid, stores under raw/invalid/ prefix.
    """
    padded_offset = f"{offset:020d}"
    dt = _parse_utc_date(event_time)
    if dt is None:
        return f"raw/invalid/topic={topic}/partition={partition}/offset={padded_offset}.json"
    return f"raw/topic={topic}/dt={dt}/partition={partition}/offset={padded_offset}.json"