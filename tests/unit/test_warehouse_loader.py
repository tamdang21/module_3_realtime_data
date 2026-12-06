import io
import json
from datetime import datetime
from unittest.mock import MagicMock

import pytest

from src.warehouse import load_events as lm

ORDER_EVENT = {
    "event_id": "O1",
    "event_type": "OrderCreated",
    "event_time": "2026-11-02T10:00:05Z",
    "order_id": "ORD-1001",
    "customer_id": "CUS-001",
    "total_amount": 300000,
    "currency": "VND",
}
VIEW_EVENT = {
    "event_id": "V1",
    "event_type": "ProductViewed",
    "event_time": "2026-11-02T10:00:10Z",
    "customer_id": "CUS-001",
    "product_id": "P-101",
    "session_id": "S-1",
    "device_type": "mobile",
}

ORDER_KEY = "raw/topic=lab6-order-events/dt=2026-11-02/partition=1/offset=00000000000000000003.json"
VIEW_KEY = "raw/topic=lab6-activity-events/dt=2026-11-02/partition=2/offset=00000000000000000009.json"


# ---------- Fake S3 / fixtures ----------
class FakeS3:
    """objects: {key: bytes | Exception}. Exception sẽ được raise khi get_object."""

    def __init__(self, objects):
        self.objects = objects

    def get_paginator(self, name):
        outer = self

        class _Paginator:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k} for k in outer.objects if k.startswith(Prefix)]}

        return _Paginator()

    def get_object(self, Bucket, Key):
        data = self.objects[Key]
        if isinstance(data, Exception):
            raise data
        return {"Body": io.BytesIO(data)}


def _fake_validate_order(event):
    if "order_id" not in event:
        raise ValueError("order_id missing")


def _fake_validate_view(event):
    if "product_id" not in event:
        raise ValueError("product_id missing")


@pytest.fixture
def make_loader(monkeypatch):
    """Tạo WarehouseLoader với S3 và ClickHouse giả. Trả về (loader, ch_mock)."""

    def _make(objects):
        s3 = FakeS3(objects)
        ch = MagicMock()
        monkeypatch.setattr(lm.boto3, "client", lambda *a, **k: s3)
        monkeypatch.setattr(lm.clickhouse_connect, "get_client", lambda *a, **k: ch)
        # Tách test khỏi serialization/validation thật
        monkeypatch.setattr(lm, "deserialize_event", lambda raw: json.loads(raw))
        monkeypatch.setattr(lm, "validate_order_created", _fake_validate_order)
        monkeypatch.setattr(lm, "validate_product_viewed", _fake_validate_view)
        loader = lm.WarehouseLoader("http://s3", "bucket", "ch", 8123, "analytics")
        return loader, ch

    return _make


def _j(event):
    return json.dumps(event).encode("utf-8")


# ---------- Hàm phụ ----------
def test_parse_event_time_z_suffix():
    assert lm._parse_event_time("2026-11-02T10:00:05Z") == datetime(2026, 11, 2, 10, 0, 5)


def test_parse_event_time_converts_offset_to_utc():
    assert lm._parse_event_time("2026-11-02T17:00:05+07:00") == datetime(2026, 11, 2, 10, 0, 5)


@pytest.mark.parametrize("bad", [None, "", "not-a-time", 123])
def test_parse_event_time_invalid(bad):
    with pytest.raises(ValueError):
        lm._parse_event_time(bad)


def test_to_uint_ok():
    assert lm._to_uint(300000) == 300000
    assert lm._to_uint("99000") == 99000


@pytest.mark.parametrize("bad", [-1, None, True])
def test_to_uint_invalid(bad):
    with pytest.raises(ValueError):
        lm._to_uint(bad)


# ---------- _build_row ----------
def test_build_row_order(make_loader):
    loader, _ = make_loader({})
    table, row = loader._build_row(ORDER_EVENT, "lab6-order-events", 1, 3)
    assert table == "orders"
    assert len(row) == len(lm.ORDER_COLUMNS)
    assert row == [
        "O1", datetime(2026, 11, 2, 10, 0, 5), "ORD-1001", "CUS-001", 300000, "VND",
        "lab6-order-events", 1, 3,
    ]


def test_build_row_product_view(make_loader):
    loader, _ = make_loader({})
    table, row = loader._build_row(VIEW_EVENT, "lab6-activity-events", 2, 9)
    assert table == "product_views"
    assert len(row) == len(lm.PRODUCT_VIEW_COLUMNS)
    assert row[2:6] == ["CUS-001", "P-101", "S-1", "mobile"]


def test_build_row_unsupported_event_type(make_loader):
    loader, _ = make_loader({})
    with pytest.raises(ValueError):
        loader._build_row({**ORDER_EVENT, "event_type": "Unknown"}, "t", 0, 0)


# ---------- load_from_prefix ----------
def test_load_inserts_valid_events(make_loader):
    loader, ch = make_loader({ORDER_KEY: _j(ORDER_EVENT), VIEW_KEY: _j(VIEW_EVENT)})
    stats = loader.load_from_prefix("raw/")

    assert stats == {"scanned": 2, "orders": 1, "product_views": 1, "skipped_invalid": 0}
    tables = [call.args[0] for call in ch.insert.call_args_list]
    assert sorted(tables) == ["orders", "product_views"]


def test_load_skips_invalid_schema_but_loads_rest(make_loader):
    bad_order = {k: v for k, v in ORDER_EVENT.items() if k != "order_id"}
    bad_key = "raw/topic=lab6-order-events/dt=2026-11-02/partition=2/offset=00000000000000000006.json"
    loader, ch = make_loader({ORDER_KEY: _j(ORDER_EVENT), bad_key: _j(bad_order)})
    stats = loader.load_from_prefix("raw/")

    assert stats["orders"] == 1
    assert stats["skipped_invalid"] == 1
    assert ch.insert.call_count == 1


def test_load_skips_malformed_json(make_loader):
    loader, ch = make_loader({ORDER_KEY: b"{not json"})
    stats = loader.load_from_prefix("raw/")
    assert stats["skipped_invalid"] == 1
    ch.insert.assert_not_called()


def test_load_skips_invalid_prefix_object_with_bad_time(make_loader):
    key = "raw/invalid/topic=lab6-order-events/partition=1/offset=00000000000000000012.json"
    loader, ch = make_loader({key: _j({**ORDER_EVENT, "event_time": "not-a-valid-time"})})
    stats = loader.load_from_prefix("raw/")
    assert stats["skipped_invalid"] == 1
    ch.insert.assert_not_called()


def test_load_respects_prefix(make_loader):
    loader, _ = make_loader({ORDER_KEY: _j(ORDER_EVENT), VIEW_KEY: _j(VIEW_EVENT)})
    stats = loader.load_from_prefix("raw/topic=lab6-order-events/")
    assert stats["scanned"] == 1
    assert stats["orders"] == 1


def test_s3_read_error_fails_job(make_loader):
    loader, ch = make_loader({ORDER_KEY: RuntimeError("s3 down")})
    with pytest.raises(RuntimeError):
        loader.load_from_prefix("raw/")
    ch.insert.assert_not_called()


def test_clickhouse_error_fails_job(make_loader):
    loader, ch = make_loader({ORDER_KEY: _j(ORDER_EVENT)})
    ch.insert.side_effect = RuntimeError("clickhouse down")
    with pytest.raises(RuntimeError):
        loader.load_from_prefix("raw/")