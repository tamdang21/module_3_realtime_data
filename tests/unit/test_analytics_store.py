import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

import pytest

from src.analytics.analytics_store import AnalyticsStore
from src.analytics.windowing import window_start_utc


def order(event_id, event_time, customer, amount):
    return {"event_id": event_id, "event_type": "OrderCreated", "event_time": event_time,
            "order_id": f"ORD-{event_id}", "customer_id": customer, "total_amount": amount}


def view(event_id, event_time, customer):
    return {"event_id": event_id, "event_type": "ProductViewed", "event_time": event_time,
            "customer_id": customer, "product_id": "P-1"}


BASE = [
    order("O1", "2026-11-02T10:00:05Z", "CUS-001", 300000),
    view("V1", "2026-11-02T10:00:08Z", "CUS-001"),
    view("V2", "2026-11-02T10:00:11Z", "CUS-002"),
    order("O2", "2026-11-02T10:00:25Z", "CUS-002", 99000),
    order("O3", "2026-11-02T10:01:05Z", "CUS-001", 150000),
    view("V4", "2026-11-02T10:01:17Z", "CUS-001"),
]


@pytest.fixture
def store():
    with tempfile.TemporaryDirectory() as tmp:
        yield AnalyticsStore(db_path=str(Path(tmp) / "scenario.db"))


def apply(store, event, offset):
    return store.process_event_transactional(
        event, window_start_utc(event["event_time"]), "lab3", 0, offset
    )


def kpis(store):
    return [
        (r["window_start_utc"], r["order_count"], r["created_order_value_vnd"],
         r["product_view_count"], r["active_customers"])
        for r in store.get_dashboard_metrics()
    ]


@pytest.fixture
def loaded(store):
    for i, e in enumerate(BASE):
        assert apply(store, e, i) is True
    return store


def test_base_events_match_handout(loaded):
    assert kpis(loaded) == [
        ("2026-11-02T10:00:00Z", 2, 399000, 2, 2),
        ("2026-11-02T10:01:00Z", 1, 150000, 1, 1),
    ]


def test_replay_does_not_change_kpi(loaded):
    before = kpis(loaded)
    assert apply(loaded, BASE[1], 100) is False
    assert kpis(loaded) == before


def test_late_event_corrects_old_window(loaded):
    assert apply(loaded, view("V3", "2026-11-02T10:00:45Z", "CUS-003"), 101) is True
    assert kpis(loaded) == [
        ("2026-11-02T10:00:00Z", 2, 399000, 3, 3),
        ("2026-11-02T10:01:00Z", 1, 150000, 1, 1),
    ]


def test_same_id_different_content_is_conflict(loaded):
    before = kpis(loaded)
    changed = dict(BASE[0], total_amount=999999)
    assert apply(loaded, changed, 102) is False
    assert kpis(loaded) == before
    with closing(loaded.get_connection()) as conn:
        reasons = [r["reason"] for r in conn.execute("SELECT reason FROM rejected_events")]
    assert len(reasons) == 1 and "DATA_QUALITY_CONFLICT" in reasons[0]


def test_failure_inside_transaction_rolls_back_everything(loaded):
    with closing(loaded.get_connection()) as conn:
        conn.execute("ALTER TABLE minute_metrics RENAME TO minute_metrics_broken")
    with pytest.raises(sqlite3.OperationalError):
        apply(loaded, order("O10", "2026-11-02T10:06:00Z", "CUS-010", 1000), 103)
    with closing(loaded.get_connection()) as conn:
        assert conn.execute("SELECT COUNT(*) FROM processed_events WHERE event_id='O10'").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM customer_minute_activity WHERE customer_id='CUS-010'").fetchone()[0] == 0


def test_window_microseconds_and_malformed_input():
    assert window_start_utc("2026-11-02T10:00:45.123456Z") == "2026-11-02T10:00:00Z"
    with pytest.raises(ValueError):
        window_start_utc("khong-phai-ngay")