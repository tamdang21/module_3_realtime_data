import base64
from contextlib import closing
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import sqlite3
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;

CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    event_time_utc TEXT NOT NULL,
    window_start_utc TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS minute_metrics (
    window_start_utc TEXT PRIMARY KEY,
    order_count INTEGER NOT NULL DEFAULT 0,
    created_order_value_vnd INTEGER NOT NULL DEFAULT 0,
    product_view_count INTEGER NOT NULL DEFAULT 0,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS customer_minute_activity (
    window_start_utc TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    first_seen_utc TEXT NOT NULL,
    PRIMARY KEY (window_start_utc, customer_id)
);

CREATE TABLE IF NOT EXISTS rejected_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset INTEGER NOT NULL,
    kafka_key TEXT,
    reason TEXT NOT NULL,
    raw_payload_base64 TEXT,
    rejected_at_utc TEXT NOT NULL,
    UNIQUE (topic, kafka_partition, kafka_offset)
);

CREATE VIEW IF NOT EXISTS dashboard_minute AS
SELECT
    m.window_start_utc,
    m.order_count,
    m.created_order_value_vnd,
    m.product_view_count,
    COALESCE(c.active_customers, 0) AS active_customers,
    m.updated_at_utc
FROM minute_metrics m
LEFT JOIN (
    SELECT window_start_utc, COUNT(DISTINCT customer_id) AS active_customers
    FROM customer_minute_activity
    GROUP BY window_start_utc
) c ON m.window_start_utc = c.window_start_utc
ORDER BY m.window_start_utc DESC;
"""


class AnalyticsStore:
    """Manages transactional SQLite storage for streaming analytics."""

    def __init__(self, db_path: str = "data/realtime_analytics.db"):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.init_db()

    def get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        return conn

    def init_db(self) -> None:
        with closing(self.get_connection()) as conn:
            conn.executescript(SCHEMA_SQL)
            conn.commit()

    def record_rejected(
        self,
        topic: str,
        partition: int,
        offset: int,
        key: Optional[str],
        reason: str,
        raw_payload_b64: Optional[str],
    ) -> bool:
        now_utc = datetime.now(timezone.utc).isoformat()
        sql = """
        INSERT OR IGNORE INTO rejected_events (
            topic, kafka_partition, kafka_offset, kafka_key, reason, raw_payload_base64, rejected_at_utc
        ) VALUES (?, ?, ?, ?, ?, ?, ?);
        """
        with closing(self.get_connection()) as conn:
            conn.execute(sql, (topic, partition, offset, key, reason, raw_payload_b64, now_utc))
            conn.commit()
        return True

    def process_event_transactional(
        self,
        event: Dict[str, Any],
        window_utc: str,
        topic: str,
        partition: int,
        offset: int,
    ) -> bool:
        """Processes a single event transactionally with idempotency.

        Returns:
            True if event was newly applied.
            False if event was a duplicate (metrics unchanged).
        """
        event_id = event["event_id"]
        event_type = event["event_type"]
        event_time = event["event_time"]
        customer_id = event["customer_id"]

        # Mỗi loại event làm tăng KPI khác nhau (tính TRƯỚC khi mở transaction)
        if event_type == "OrderCreated":
            total_amount = event["total_amount"]
            if isinstance(total_amount, bool) or not isinstance(total_amount, int):
                raise ValueError("total_amount must be an integer (VND)")
            order_inc, value_inc, view_inc = 1, total_amount, 0
        elif event_type == "ProductViewed":
            order_inc, value_inc, view_inc = 0, 0, 1
        else:
            raise ValueError(f"Unsupported event_type: {event_type!r}")

        # JSON chuẩn hóa (sắp xếp key) để so sánh nội dung giữa lần đầu và lần replay
        payload_json = json.dumps(event, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        now_utc = datetime.now(timezone.utc).isoformat()

        conn = self.get_connection()
        conn.isolation_level = None  # tự quản lý transaction bằng BEGIN/COMMIT/ROLLBACK
        try:
            # 1. BEGIN IMMEDIATE: giành khóa ghi ngay, writer khác phải chờ (không bị lỗi giữa chừng)
            conn.execute("BEGIN IMMEDIATE")
            try:
                # 2. Deduplication: event_id đã được áp dụng chưa?
                existing = conn.execute(
                    "SELECT payload_json FROM processed_events WHERE event_id = ?;",
                    (event_id,),
                ).fetchone()

                if existing is not None:
                    if existing["payload_json"] == payload_json:
                        # Cùng ID, cùng nội dung -> replay: không đổi KPI
                        logger.info(
                            "[DUPLICATE] event_id=%s at [%s:%d@%d] ignored (replay).",
                            event_id, topic, partition, offset,
                        )
                    else:
                        # Cùng ID nhưng nội dung khác -> lỗi chất lượng dữ liệu, KHÔNG áp dụng
                        logger.warning(
                            "[CONFLICT] event_id=%s at [%s:%d@%d] has different content.",
                            event_id, topic, partition, offset,
                        )
                        raw_b64 = base64.b64encode(payload_json.encode("utf-8")).decode("ascii")
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO rejected_events (
                                topic, kafka_partition, kafka_offset, kafka_key,
                                reason, raw_payload_base64, rejected_at_utc
                            ) VALUES (?, ?, ?, ?, ?, ?, ?);
                            """,
                            (
                                topic, partition, offset, None,
                                f"DATA_QUALITY_CONFLICT: event_id {event_id} already exists with different content",
                                raw_b64, now_utc,
                            ),
                        )
                    conn.execute("COMMIT")
                    return False

                # 3. Ghi dấu event đã xử lý (PRIMARY KEY event_id là chốt chặn cuối cùng)
                conn.execute(
                    """
                    INSERT INTO processed_events (
                        event_id, event_type, event_time_utc, window_start_utc, customer_id,
                        topic, kafka_partition, kafka_offset, payload_json, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        event_id, event_type, event_time, window_utc, customer_id,
                        topic, partition, offset, payload_json, now_utc,
                    ),
                )

                # 4. Khách hàng hoạt động trong cửa sổ (PK kép tự loại trùng)
                conn.execute(
                    """
                    INSERT OR IGNORE INTO customer_minute_activity
                        (window_start_utc, customer_id, first_seen_utc)
                    VALUES (?, ?, ?);
                    """,
                    (window_utc, customer_id, event_time),
                )

                # 5. UPSERT: cửa sổ chưa có thì tạo, đã có thì cộng dồn
                conn.execute(
                    """
                    INSERT INTO minute_metrics (
                        window_start_utc, order_count, created_order_value_vnd,
                        product_view_count, updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(window_start_utc) DO UPDATE SET
                        order_count = order_count + excluded.order_count,
                        created_order_value_vnd = created_order_value_vnd + excluded.created_order_value_vnd,
                        product_view_count = product_view_count + excluded.product_view_count,
                        updated_at_utc = excluded.updated_at_utc;
                    """,
                    (window_utc, order_inc, value_inc, view_inc, now_utc),
                )

                # 6. COMMIT: bốn thao tác trên cùng thành công hoặc cùng không có gì
                conn.execute("COMMIT")
                return True
            except Exception:
                # Có lỗi bất kỳ -> hoàn tác toàn bộ rồi ném lỗi lên để consumer KHÔNG commit Kafka
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

    def get_dashboard_metrics(self) -> List[Dict[str, Any]]:
        with closing(self.get_connection()) as conn:
            cursor = conn.execute("SELECT * FROM dashboard_minute ORDER BY window_start_utc ASC;")
            return [dict(row) for row in cursor.fetchall()]