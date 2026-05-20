"""
dynamic_producer.py — Publish rows from any configured DB source to Kafka.

Reads DB Source Config + DB Table Mapping from ERPNext, connects to the
source database, and publishes each row as a JSON Kafka message.

Usage (via bench execute):
    bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run
    bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run \
        --kwargs '{"db_source":"Local SQLite","mapping_name":"Items to ERPNext"}'
"""

import json
import traceback

import frappe
from confluent_kafka import Producer

from erp_kafka_bridge.erp_kafka_bridge.doctype.db_source_config.db_source_config import (
    fetch_rows,
    mark_published,
)
from erp_kafka_bridge.erp_kafka_bridge.doctype.db_table_mapping.db_table_mapping import (
    get_active_mappings,
)


def _get_producer():
    bootstrap = (
        frappe.db.get_single_value("Kafka Bridge Config", "bootstrap_servers")
        or "localhost:9092"
    )
    return Producer({"bootstrap.servers": bootstrap, "acks": "all"})


def _build_raw_payload(row, field_mappings):
    """Send raw source column values — consumer applies transforms using DB Field Mapping config."""
    return {fm.source_column: row.get(fm.source_column) for fm in field_mappings}


def run(db_source=None, mapping_name=None):
    """
    Publish rows from configured DB sources to Kafka.
    Args:
        db_source:    only run mappings for this DB Source Config name
        mapping_name: only run this specific DB Table Mapping
    """
    mappings = get_active_mappings(db_source=db_source)

    if mapping_name:
        mappings = [m for m in mappings if m.name == mapping_name]

    if not mappings:
        print("[Dynamic Producer] No active mappings found.")
        return

    producer = _get_producer()
    total_sent = 0
    total_errors = 0

    for mapping in mappings:
        print(f"\n[{mapping.name}] {mapping.db_source} → {mapping.source_table} → {mapping.kafka_topic}")

        if not mapping.field_mappings:
            print(f"  [SKIP] No field mappings configured.")
            continue

        try:
            conn, rows = fetch_rows(
                config_name=mapping.db_source,
                source_table=mapping.source_table,
                where_clause=mapping.where_clause or None,
                published_flag_column=mapping.published_flag_column or None,
            )
        except Exception:
            print(f"  [ERROR] Could not connect/query: {traceback.format_exc()[:300]}")
            total_errors += 1
            continue

        db_type = frappe.db.get_value("DB Source Config", mapping.db_source, "db_type")
        sent_this = 0

        for row in rows:
            try:
                payload = _build_raw_payload(row, mapping.field_mappings)
                pk_value = row.get(mapping.primary_key_column)
                msg_key = str(pk_value) if pk_value is not None else None

                producer.produce(
                    mapping.kafka_topic,
                    key=msg_key.encode() if msg_key else None,
                    value=json.dumps(payload).encode(),
                )
                producer.poll(0)

                if mapping.published_flag_column and pk_value is not None:
                    mark_published(
                        conn=conn,
                        db_type=db_type,
                        source_table=mapping.source_table,
                        published_flag_column=mapping.published_flag_column,
                        pk_column=mapping.primary_key_column,
                        pk_value=pk_value,
                    )

                sent_this += 1
                print(f"  SENT key={msg_key}")

            except Exception:
                print(f"  [FAIL] row={row}: {traceback.format_exc()[:200]}")
                total_errors += 1

        producer.flush()
        conn.close()
        total_sent += sent_this
        print(f"  Sent {sent_this} rows from {mapping.source_table}")

    print(f"\n[Dynamic Producer] Done. Total sent: {total_sent} | Errors: {total_errors}")
