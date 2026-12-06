import argparse
from datetime import datetime, timezone
import logging
import os
import re
from typing import Any, Dict, List, Optional
import boto3
from botocore.client import Config
import clickhouse_connect

from src.common.serialization import deserialize_event
from src.common.validation import validate_order_created, validate_product_viewed

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("warehouse_loader")

# Key dạng: .../topic=<topic>/dt=<date>/partition=<p>/offset=<o>.json
KEY_PATTERN = re.compile(
    r"topic=(?P<topic>[^/]+)/(?:dt=[^/]+/)?partition=(?P<partition>\d+)/offset=(?P<offset>\d+)\.json$"
)

# Khớp với init.sql (loaded_at_utc có DEFAULT nên không cần insert).
ORDER_COLUMNS = [
    "event_id", "event_time", "order_id", "customer_id", "total_amount", "currency",
    "kafka_topic", "kafka_partition", "kafka_offset",
]
PRODUCT_VIEW_COLUMNS = [
    "event_id", "event_time", "customer_id", "product_id", "session_id", "device_type",
    "kafka_topic", "kafka_partition", "kafka_offset",
]


def _parse_event_time(value: Any) -> datetime:
    """ISO-8601 -> datetime UTC (naive coi như UTC). Raise ValueError nếu sai."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("event_time missing")
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).replace(tzinfo=None)  # ClickHouse DateTime: UTC naive


def _to_uint(value: Any) -> int:
    """total_amount là UInt64: ép về int không âm. Raise ValueError nếu sai."""
    if isinstance(value, bool) or value is None:
        raise ValueError(f"invalid amount: {value!r}")
    num = int(value)
    if num < 0:
        raise ValueError(f"negative amount: {num}")
    return num


def _first(event: Dict[str, Any], *names: str) -> Any:
    """Lấy field đầu tiên có giá trị trong danh sách tên (hỗ trợ tên cũ/mới)."""
    for name in names:
        val = _field(event, name)
        if val is not None:
            return val
    return None


def _field(event: Dict[str, Any], name: str) -> Any:
    """Lấy field ở top-level, nếu không có thì tìm trong event['payload']."""
    if name in event:
        return event[name]
    payload = event.get("payload")
    if isinstance(payload, dict):
        return payload.get(name)
    return None


class WarehouseLoader:
    """Reads raw JSON objects from S3 Data Lake, validates schemas,

    and loads into ClickHouse analytical tables.
    """

    def __init__(
        self,
        s3_endpoint: str,
        bucket_name: str,
        clickhouse_host: str,
        clickhouse_port: int,
        clickhouse_db: str,
        clickhouse_user: str = "default",
        clickhouse_password: str = "",
        aws_access_key: str = "anykey",
        aws_secret_key: str = "anysecret",
    ):
        self.bucket_name = bucket_name
        self.s3_client = boto3.client(
            "s3",
            endpoint_url=s3_endpoint,
            aws_access_key_id=aws_access_key,
            aws_secret_access_key=aws_secret_key,
            config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
            region_name="us-east-1",
        )
        self.ch_client = clickhouse_connect.get_client(
            host=clickhouse_host,
            port=clickhouse_port,
            database=clickhouse_db,
            username=clickhouse_user,
            password=clickhouse_password,
        )

    def _iter_keys(self, prefix: str):
        paginator = self.s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket_name, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if key.endswith(".json"):
                    yield key

    def _build_row(self, event: Dict[str, Any], topic: str, partition: int, offset: int):
        """Trả về (table, row). Raise ValueError nếu event sai schema/loại không hỗ trợ."""
        event_type = event.get("event_type")
        event_time = _parse_event_time(_field(event, "event_time"))
        source = [topic, partition, offset]

        if event_type == "OrderCreated":
            validate_order_created(event)
            row = [
                _field(event, "event_id"), event_time, _field(event, "order_id"),
                _first(event, "customer_id", "user_id"),
                _to_uint(_field(event, "total_amount")), _field(event, "currency"),
                *source,
            ]
            return "orders", row
        if event_type == "ProductViewed":
            validate_product_viewed(event)
            row = [
                _field(event, "event_id"), event_time,
                _first(event, "customer_id", "user_id"), _field(event, "product_id"),
                _first(event, "session_id") or "", _first(event, "device_type") or "",
                *source,
            ]
            return "product_views", row
        raise ValueError(f"unsupported event_type: {event_type!r}")

    def load_from_prefix(self, prefix: str = "raw/") -> Dict[str, int]:
        stats = {"scanned": 0, "orders": 0, "product_views": 0, "skipped_invalid": 0}
        batches: Dict[str, List[list]] = {"orders": [], "product_views": []}

        for key in self._iter_keys(prefix):
            stats["scanned"] += 1

            # Lỗi đọc S3 (kể cả ClientError) KHÔNG bắt -> job fail để chạy lại.
            body = self.s3_client.get_object(Bucket=self.bucket_name, Key=key)["Body"].read()

            m = KEY_PATTERN.search(key)
            if not m:
                logger.warning("Skip %s: cannot parse topic/partition/offset from key", key)
                stats["skipped_invalid"] += 1
                continue
            topic, partition, offset = m["topic"], int(m["partition"]), int(m["offset"])

            # Chỉ event sai schema mới được bỏ qua.
            try:
                event = deserialize_event(body)
                table, row = self._build_row(event, topic, partition, offset)
            except Exception as exc:  # noqa: BLE001 - mọi lỗi parse/validate = event không hợp lệ
                logger.warning("Skip invalid event %s: %s", key, exc)
                stats["skipped_invalid"] += 1
                continue

            batches[table].append(row)

        # Lỗi ClickHouse không bắt -> job fail.
        if batches["orders"]:
            self.ch_client.insert("orders", batches["orders"], column_names=ORDER_COLUMNS)
            stats["orders"] = len(batches["orders"])
        if batches["product_views"]:
            self.ch_client.insert(
                "product_views", batches["product_views"], column_names=PRODUCT_VIEW_COLUMNS
            )
            stats["product_views"] = len(batches["product_views"])

        logger.info("Load finished: %s", stats)
        return stats


def main():
    default_s3 = os.getenv("S3_ENDPOINT_URL", "http://object-storage:8333")
    default_bucket = os.getenv("S3_BUCKET_NAME", "ecommerce-raw")
    default_ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    default_ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    default_ch_db = os.getenv("CLICKHOUSE_DB", "analytics")
    default_ch_user = os.getenv("CLICKHOUSE_USER", "default")
    default_ch_password = os.getenv("CLICKHOUSE_PASSWORD", "")
    default_access = os.getenv("AWS_ACCESS_KEY_ID", "anykey")
    default_secret = os.getenv("AWS_SECRET_ACCESS_KEY", "anysecret")

    parser = argparse.ArgumentParser(description="Load S3 raw events to ClickHouse.")
    parser.add_argument("--prefix", type=str, default="raw/")
    args = parser.parse_args()

    loader = WarehouseLoader(
        s3_endpoint=default_s3,
        bucket_name=default_bucket,
        clickhouse_host=default_ch_host,
        clickhouse_port=default_ch_port,
        clickhouse_db=default_ch_db,
        clickhouse_user=default_ch_user,
        clickhouse_password=default_ch_password,
        aws_access_key=default_access,
        aws_secret_key=default_secret,
    )
    loader.load_from_prefix(prefix=args.prefix)


if __name__ == "__main__":
    main()