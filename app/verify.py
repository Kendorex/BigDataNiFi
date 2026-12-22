import json
import os
import time
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition

from common import pg_connection
from metabase_setup import DASHBOARD_NAME, dashboard, login, mb
from nifi_flow import flow_status
from report_check import check_reports, require
from source import read_sales


def wait_for_load(rows):
    consumer = KafkaConsumer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
                             group_id="nifi-sales-lab5", enable_auto_commit=False)
    try:
        topic = os.getenv("KAFKA_TOPIC", "sales")
        partitions = consumer.partitions_for_topic(topic)
        require(bool(partitions), "Kafka topic missing")
        ends = consumer.end_offsets([TopicPartition(topic, partition) for partition in partitions])
        deadline = time.monotonic() + int(os.getenv("VERIFY_TIMEOUT", "180"))
        while time.monotonic() < deadline:
            offsets_ok = all((consumer.committed(partition) or 0) >= end for partition, end in ends.items())
            flow = flow_status()
            processors = flow["processors"]
            failures = next(item for item in processors if item["component"]["name"] == "Save failed records")
            failed_count = failures["status"]["aggregateSnapshot"]["flowFilesIn"]
            require(failed_count == 0, "NiFi sent records to failure storage; inspect NiFi queues and bulletins")
            running = all(item["component"]["state"] == "RUNNING" for item in processors)
            queued = sum(item["status"]["aggregateSnapshot"]["flowFilesQueued"] for item in flow["connections"])
            writer = next(item for item in processors if item["component"]["name"] == "PostgreSQL raw sales UPSERT")
            active = writer["status"]["aggregateSnapshot"]["activeThreadCount"]
            with pg_connection() as connection:
                count = connection.execute("SELECT count(*) AS rows FROM raw_sales").fetchone()["rows"]
            if offsets_ok and running and queued == 0 and active == 0 and count == len(rows):
                print(f"STREAM OK: {sum(ends.values())} Kafka messages consumed, NiFi queues empty", flush=True)
                return
            time.sleep(2)
        raise TimeoutError(f"NiFi load incomplete: rows={count}, queued={queued}, offsets_ok={offsets_ok}")
    finally:
        consumer.close()


def typed_sales(rows):
    integers = {"id", "customer_age", "product_quantity", "sale_customer_id", "sale_seller_id",
                "sale_product_id", "sale_quantity", "product_reviews"}
    decimals = {"product_price", "sale_total_price", "product_weight", "product_rating"}
    dates = {"sale_date", "product_release_date", "product_expiry_date"}
    result = []
    for row in rows:
        converted = {}
        for name, value in row.items():
            if value is None:
                converted[name] = None
            elif name in integers:
                converted[name] = int(value)
            elif name in decimals:
                converted[name] = Decimal(value)
            elif name in dates:
                converted[name] = datetime.strptime(value, "%m/%d/%Y").date()
            else:
                converted[name] = value
        result.append(converted)
    return result


def check_metabase():
    token = login()
    board = dashboard(token)
    board = mb(f"/api/dashboard/{board['id']}", token=token)
    definitions = json.loads(Path("/dashboards/cards.json").read_text(encoding="utf-8"))
    cards = board["dashcards"]
    require(len(cards) == len(definitions) == 18, f"Expected 18 visualizations on {DASHBOARD_NAME}")
    names = set()
    with pg_connection() as connection:
        for dashcard in cards:
            card_id = dashcard["card_id"]
            card = mb(f"/api/card/{card_id}", token=token)
            definition = next(item for item in definitions if item["name"] == card["name"])
            require(card["name"] not in names, "Duplicate dashboard card")
            names.add(card["name"])
            require(card["display"] == definition["display"], f"Incorrect display: {card['name']}")
            response = mb(f"/api/card/{card_id}/query", "POST", {"ignore_cache": True}, token)
            require(response.get("status") == "completed", f"Metabase query failed: {card['name']}: {response}")
            expected = connection.execute(definition["query"]).fetchall()
            actual = response["data"]["rows"]
            require(len(actual) == len(expected) > 0, f"Metabase returned wrong row count: {card['name']}")
            columns = [column["name"] for column in response["data"]["cols"]]
            for actual_row, expected_row in zip(actual, expected):
                for name, value in zip(columns, actual_row):
                    original = expected_row[name]
                    if isinstance(original, (int, float, Decimal)):
                        require(value is not None and abs(Decimal(str(value)) - Decimal(str(original))) <= Decimal("0.000001"),
                                f"Metabase value mismatch: {card['name']}.{name}")
                    else:
                        require(value == original, f"Metabase value mismatch: {card['name']}.{name}")
    print(f"METABASE OK: all 18 saved visualizations execute and match PostgreSQL; /dashboard/{board['id']}", flush=True)


def verify():
    rows = read_sales()
    wait_for_load(rows)
    expected = {row["event_id"]: row for row in rows}
    require(len(expected) == 10000, "Duplicate source event IDs")
    with pg_connection() as connection:
        actual = connection.execute("SELECT * FROM raw_sales").fetchall()
    require(len(actual) == len(expected), "Unexpected raw row count")
    for row in actual:
        require(row == expected.get(row["event_id"]), f"Source mismatch: {row['event_id']}")
    print("SOURCE OK: all 53 fields of all 10000 CSV records preserved in PostgreSQL", flush=True)
    converted = typed_sales(rows)
    check_reports(converted)
    check_metabase()
    print(f"CHECK OK: {len(rows)} sales, {sum(r['sale_quantity'] for r in converted)} units, "
          f"revenue {sum(r['sale_total_price'] for r in converted)}", flush=True)
