from datetime import datetime
import json
from pathlib import Path
from typing import Any, Dict
import jsonschema


class ValidationError(Exception):
    """Custom exception raised when an event violates schema or business logic."""

    def __init__(self, message: str, error_type: str = "VALIDATION_ERROR"):
        super().__init__(message)
        self.error_type = error_type


_SCHEMA_CACHE: Dict[str, Dict[str, Any]] = {}

def _check_utc_timestamp(value: Any) -> None:
    """Kiểm tra event_time là ISO-8601, có timezone và là UTC."""
    if not isinstance(value, str):
        raise ValidationError("event_time phải là chuỗi", "INVALID_TIMESTAMP")
    try:
        ts = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValidationError(f"event_time không hợp lệ: {exc}", "INVALID_TIMESTAMP")
    if ts.tzinfo is None or ts.utcoffset().total_seconds() != 0:
        raise ValidationError("event_time phải có timezone UTC", "INVALID_TIMESTAMP")

def load_schema(schema_name: str) -> Dict[str, Any]:
    """Loads and caches a JSON schema from the contracts directory."""
    if schema_name not in _SCHEMA_CACHE:
        current_dir = Path(__file__).resolve().parent
        repo_root = current_dir.parent.parent
        schema_path = repo_root / "contracts" / schema_name

        if not schema_path.exists():
            raise FileNotFoundError(f"Schema not found at {schema_path}")

        with open(schema_path, "r", encoding="utf-8") as f:
            _SCHEMA_CACHE[schema_name] = json.load(f)

    return _SCHEMA_CACHE[schema_name]
def _validate_schema(event: Dict[str, Any], schema_name: str) -> None:
    schema = load_schema(schema_name)
    try:
        jsonschema.validate(instance=event, schema=schema)
    except jsonschema.ValidationError as exc:
        path = "/".join(str(p) for p in exc.absolute_path) or "<root>"
        raise ValidationError(
            f"Schema validation failed at {path}: {exc.message}", "SCHEMA_VIOLATION"
        ) from exc

def validate_order_created(event: Dict[str, Any]) -> None:
    # 1. Boolean không được chấp nhận ở trường số.
    #    (bool là lớp con của int trong Python nên phải loại riêng)
    numeric_fields = [
        ("event_version", event.get("event_version")),
        ("total_amount", event.get("total_amount")),
    ]
    items = event.get("items")
    if isinstance(items, list):
        for i, item in enumerate(items):
            if isinstance(item, dict):
                numeric_fields.append((f"items[{i}].quantity", item.get("quantity")))
                numeric_fields.append((f"items[{i}].unit_price", item.get("unit_price")))
    for name, value in numeric_fields:
        if isinstance(value, bool):
            raise ValidationError(
                f"Boolean không hợp lệ cho trường số {name}", "SCHEMA_VIOLATION"
            )

    # 2. Tầng schema (lược đồ dữ liệu)
    _validate_schema(event, "order_created.schema.json")

    # 3. Timestamp UTC
    _check_utc_timestamp(event["event_time"])

    # 4. Business invariant (ràng buộc nghiệp vụ)
    expected = sum(i["quantity"] * i["unit_price"] for i in event["items"])
    if event["total_amount"] != expected:
        raise ValidationError(
            f"Business invariant failed: total_amount={event['total_amount']} "
            f"khác tổng các item={expected}",
            "INVARIANT_VIOLATION",
        )


def validate_product_viewed(event: Dict[str, Any]) -> None:
    _validate_schema(event, "product_viewed.schema.json")
    _check_utc_timestamp(event["event_time"])
