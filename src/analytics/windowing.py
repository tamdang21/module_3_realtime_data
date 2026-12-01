from datetime import datetime, timezone
from typing import Union


def window_start_utc(event_time: Union[str, datetime]) -> str:
    """Converts a timezone-aware ISO-8601 timestamp to UTC and floors it to a 1-minute window.

    Output format: YYYY-MM-DDTHH:MM:00Z

    Raises:
        ValueError: If event_time is naive (lacks timezone) or malformed.
    """
    # 1. Parse chuỗi ISO-8601 sang datetime (nhận cả datetime có sẵn)
    if isinstance(event_time, datetime):
        dt = event_time
    elif isinstance(event_time, str):
        try:
            # Python < 3.11 không hiểu hậu tố "Z", nên đổi sang +00:00 cho chắc
            dt = datetime.fromisoformat(event_time.strip().replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"event_time is malformed: {event_time!r}") from exc
    else:
        raise ValueError(f"event_time must be str or datetime, got {type(event_time).__name__}")

    # 2. Từ chối timestamp không có múi giờ (naive)
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"event_time is naive (requires timezone): {event_time!r}")

    # 3. Chuyển sang UTC TRƯỚC, rồi mới làm tròn giây và micro-giây về 0
    dt = dt.astimezone(timezone.utc).replace(second=0, microsecond=0)

    # 4. Trả về đúng định dạng yêu cầu
    return dt.strftime("%Y-%m-%dT%H:%M:00Z")