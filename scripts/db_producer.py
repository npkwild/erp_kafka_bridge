"""
db_producer.py — Read rows from local SQLite DB and publish to Kafka.

Publishes in order:
  1. All customers  → erp.masters.customer
  2. All items      → erp.masters.item
  3. All invoices   → erp.sales_invoices  (marks each as published=1 after send)

The message format matches exactly what the existing Kafka transformers expect:
  transform_customer / transform_item / transform_invoice in erp_kafka_bridge.

Usage:
  cd /home/npk/frappe-bench
  python apps/erp_kafka_bridge/scripts/db_producer.py [--db ./local_erp.db]

Requires:
  - Kafka running at localhost:9092  (docker compose up in ~/kafka-local/)
  - local_erp.db seeded via seed_db.py
"""

import argparse
import json
import sqlite3

from confluent_kafka import Producer

BOOTSTRAP_SERVERS = "localhost:9092"

TOPIC_CUSTOMER = "erp.masters.customer"
TOPIC_ITEM     = "erp.masters.item"
TOPIC_INVOICE  = "erp.sales_invoices"


def get_producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "acks": "all",
    })


def publish(producer, topic, key, payload):
    producer.produce(
        topic,
        key=str(key).encode(),
        value=json.dumps(payload).encode(),
    )
    producer.flush()
    print(f"  SENT [{topic}]  key={key}")


def publish_customers(conn, producer):
    print("\n--- Publishing CUSTOMERS ---")
    rows = conn.execute(
        "SELECT cust_code, cust_name, is_company, cust_group, territory, mobile, email FROM customers"
    ).fetchall()

    for row in rows:
        payload = {
            "CUST_CODE":   row[0],
            "CUST_NAME":   row[1],
            "IS_COMPANY":  bool(row[2]),
            "CUST_GROUP":  row[3],
            "TERRITORY":   row[4],
            "MOBILE":      row[5],
            "EMAIL":       row[6],
        }
        publish(producer, TOPIC_CUSTOMER, row[0], payload)

    print(f"  Total customers sent: {len(rows)}")


def publish_items(conn, producer):
    print("\n--- Publishing ITEMS ---")
    rows = conn.execute(
        "SELECT item_code, item_name, item_group, uom, is_stock_item, standard_rate, description FROM items"
    ).fetchall()

    for row in rows:
        payload = {
            "ITEM_CODE":     row[0],
            "ITEM_NAME":     row[1],
            "ITEM_GROUP":    row[2],
            "UOM":           row[3],
            "IS_STOCK_ITEM": bool(row[4]),
            "STANDARD_RATE": row[5],
            "DESCRIPTION":   row[6],
        }
        publish(producer, TOPIC_ITEM, row[0], payload)

    print(f"  Total items sent: {len(rows)}")


def publish_invoices(conn, producer):
    print("\n--- Publishing INVOICES ---")
    invoices = conn.execute(
        "SELECT id, inv_date, due_date, cust_code, currency FROM invoices WHERE published = 0"
    ).fetchall()

    if not invoices:
        print("  No unpublished invoices found. Re-seed the DB to republish.")
        return

    for inv in invoices:
        inv_id, inv_date, due_date, cust_code, currency = inv

        lines = conn.execute(
            "SELECT item_code, qty, unit_price FROM invoice_lines WHERE invoice_id = ?",
            (inv_id,)
        ).fetchall()

        payload = {
            "id":       inv_id,
            "INV_DATE": inv_date,
            "DUE_DATE": due_date,
            "CUST_CODE": cust_code,
            "CURRENCY": currency,
            "lines": [
                {
                    "ITEM_CODE":   l[0],
                    "QTY":         l[1],
                    "UNIT_PRICE":  l[2],
                }
                for l in lines
            ],
        }
        publish(producer, TOPIC_INVOICE, inv_id, payload)

        conn.execute("UPDATE invoices SET published = 1 WHERE id = ?", (inv_id,))
        conn.commit()

    print(f"  Total invoices sent: {len(invoices)}")


def main():
    parser = argparse.ArgumentParser(description="DB → Kafka producer")
    parser.add_argument("--db", default="local_erp.db", help="Path to SQLite DB file")
    parser.add_argument(
        "--only",
        choices=["customers", "items", "invoices"],
        default=None,
        help="Publish only one entity type (default: all in order)",
    )
    args = parser.parse_args()

    conn     = sqlite3.connect(args.db)
    producer = get_producer()

    print(f"[db_producer] Connected to {args.db}")
    print(f"[db_producer] Kafka bootstrap: {BOOTSTRAP_SERVERS}\n")

    if args.only == "customers":
        publish_customers(conn, producer)
    elif args.only == "items":
        publish_items(conn, producer)
    elif args.only == "invoices":
        publish_invoices(conn, producer)
    else:
        publish_customers(conn, producer)
        publish_items(conn, producer)
        publish_invoices(conn, producer)

    conn.close()
    print("\n[db_producer] Done.")


if __name__ == "__main__":
    main()
