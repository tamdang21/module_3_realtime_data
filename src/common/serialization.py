import json
from typing import Any, Dict
def serialize_event(event: dict) -> bytes:
    return json.dumps(event, ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def deserialize_event(raw: bytes) -> dict:
    if not isinstance(raw, (bytes, bytearray)):
        raise TypeError("raw phải là bytes")
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid JSON format: {exc}") from exc