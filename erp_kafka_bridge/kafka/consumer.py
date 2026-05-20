import frappe
import json
import traceback
from confluent_kafka import Consumer, KafkaError, Producer

from erp_kafka_bridge.kafka.transformers.customer import transform_customer
from erp_kafka_bridge.kafka.transformers.item import transform_item
from erp_kafka_bridge.kafka.transformers.sales_invoice import transform_invoice

TRANSFORMER_MAP = {
    "erp.masters.customer": transform_customer,
    "erp.masters.item": transform_item,
    "erp.sales_invoices": transform_invoice,
}


def _dynamic_transform(record, mapping):
    """Transform a Kafka payload dict into an ERPNext doc dict using DB Table Mapping config."""
    doc = {"doctype": mapping.target_doctype}
    for fm in mapping.field_mappings:
        src = fm.source_column
        tgt = fm.target_field
        transform = fm.transform_type or "Direct"

        if transform == "Constant":
            doc[tgt] = fm.constant_value
        elif transform == "Value Map":
            raw_value = record.get(src)
            try:
                vmap = json.loads(fm.value_map_json or "{}")
            except Exception:
                vmap = {}
            doc[tgt] = vmap.get(str(raw_value), raw_value)
        else:
            doc[tgt] = record.get(src)

    if mapping.name_target_field and doc.get(mapping.name_target_field):
        doc["name"] = doc[mapping.name_target_field]

    return doc


def _resolve_transformer(topic):
    """
    Return (transformer_fn_or_None, dynamic_mapping_or_None).
    Prefers dynamic mapping from DB Table Mapping; falls back to static TRANSFORMER_MAP.
    """
    try:
        from erp_kafka_bridge.erp_kafka_bridge.doctype.db_table_mapping.db_table_mapping import (
            get_mapping_for_topic,
        )
        mapping = get_mapping_for_topic(topic)
        if mapping:
            return None, mapping
    except Exception:
        pass
    return TRANSFORMER_MAP.get(topic), None


def _load_config():
    """Load Kafka Bridge Config from the DB and return bootstrap/consumer/ctx dicts."""
    fields = [
        "bootstrap_servers", "consumer_group_id", "is_active",
        "company", "selling_price_list", "income_account", "cost_center", "debit_to",
    ]
    values = {f: frappe.db.get_single_value("Kafka Bridge Config", f) for f in fields}

    missing = [f for f in ["company", "income_account", "cost_center", "debit_to", "selling_price_list"]
               if not values.get(f)]
    if missing:
        frappe.throw(f"Kafka Bridge Config: missing required fields: {missing}")

    return values


def run_consumer(topic_override=None):
    cfg = _load_config()

    bootstrap_servers = cfg["bootstrap_servers"] or "localhost:9092"
    group_id = cfg["consumer_group_id"] or "erpnext-consumer"

    # ctx is passed to every transformer — contains company-level ERPNext defaults
    ctx = {
        "company":             cfg["company"],
        "selling_price_list":  cfg["selling_price_list"],
        "income_account":      cfg["income_account"],
        "cost_center":         cfg["cost_center"],
        "debit_to":            cfg["debit_to"],
    }

    if topic_override:
        topics = topic_override
    else:
        topics = frappe.db.get_all(
            "Kafka Topic Config",
            filters={"parent": "Kafka Bridge Config", "is_enabled": 1},
            fields=["topic_name"],
            order_by="idx asc",
        )
        topics = [r.topic_name for r in topics]

    if not topics:
        topics = list(TRANSFORMER_MAP.keys())

    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "session.timeout.ms": 30000,
        "heartbeat.interval.ms": 10000,
    })

    consumer.subscribe(topics)
    print(f"[Kafka Worker] Company: {ctx['company']} | Topics: {topics}")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                frappe.logger("kafka_consumer").error(f"Kafka error: {msg.error()}")
                continue

            topic = msg.topic()
            transformer, dyn_mapping = _resolve_transformer(topic)

            if not transformer and not dyn_mapping:
                frappe.logger("kafka_consumer").warning(f"No transformer for topic: {topic}. Skipping.")
                consumer.commit(message=msg)
                continue

            try:
                raw = msg.value().decode("utf-8")
                record = json.loads(raw)
                if dyn_mapping:
                    doc_dict = _dynamic_transform(record, dyn_mapping)
                else:
                    doc_dict = transformer(record, ctx)

                existing = None
                if doc_dict.get("name"):
                    existing = frappe.db.exists(doc_dict["doctype"], doc_dict["name"])

                if existing:
                    doc = frappe.get_doc(doc_dict["doctype"], existing)
                    doc.update(doc_dict)
                    doc.save(ignore_permissions=True)
                else:
                    doc = frappe.get_doc(doc_dict)
                    doc.insert(ignore_permissions=True)

                frappe.db.commit()

                entity_id = doc_dict.get("name") or getattr(doc, "name", "") or record.get("id", "")
                _log_sync(
                    topic=topic,
                    partition=msg.partition(),
                    offset=msg.offset(),
                    entity_type=doc_dict.get("doctype", ""),
                    entity_id=entity_id,
                    status="Success",
                    raw_payload=raw,
                )
                consumer.commit(message=msg)
                print(f"[OK] {topic} | {doc_dict['doctype']} | {entity_id}")

            except Exception:
                err = traceback.format_exc()
                frappe.logger("kafka_consumer").error(f"Transform/insert error:\n{err}")
                print(f"[FAIL] {topic} | {err[:200]}")

                _log_sync(
                    topic=topic,
                    partition=msg.partition(),
                    offset=msg.offset(),
                    entity_type="",
                    entity_id="",
                    status="Failed",
                    error_message=err,
                    raw_payload=msg.value().decode("utf-8"),
                )
                _publish_dlq(bootstrap_servers=bootstrap_servers, original_msg=msg, error=err)
                consumer.commit(message=msg)

    except KeyboardInterrupt:
        print("\n[Kafka Worker] Stopped by user.")
    finally:
        consumer.close()


def run_consumer_batch(topic_override=None, idle_timeout=8):
    """Process available messages and exit after idle_timeout seconds of no new messages."""
    cfg = _load_config()

    bootstrap_servers = cfg["bootstrap_servers"] or "localhost:9092"
    group_id = cfg["consumer_group_id"] or "erpnext-consumer"

    ctx = {
        "company":             cfg["company"],
        "selling_price_list":  cfg["selling_price_list"],
        "income_account":      cfg["income_account"],
        "cost_center":         cfg["cost_center"],
        "debit_to":            cfg["debit_to"],
    }

    if topic_override:
        topics = topic_override
    else:
        topics = frappe.db.get_all(
            "Kafka Topic Config",
            filters={"parent": "Kafka Bridge Config", "is_enabled": 1},
            fields=["topic_name"],
            order_by="idx asc",
        )
        topics = [r.topic_name for r in topics]

    if not topics:
        topics = list(TRANSFORMER_MAP.keys())

    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "session.timeout.ms": 30000,
        "heartbeat.interval.ms": 10000,
    })

    consumer.subscribe(topics)
    print(f"[Kafka Batch] Company: {ctx['company']} | Topics: {topics}")

    idle_count = 0
    processed = 0

    try:
        while idle_count < idle_timeout:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                idle_count += 1
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    idle_count += 1
                    continue
                frappe.logger("kafka_consumer").error(f"Kafka error: {msg.error()}")
                idle_count += 1
                continue

            idle_count = 0
            topic = msg.topic()
            transformer, dyn_mapping = _resolve_transformer(topic)

            if not transformer and not dyn_mapping:
                consumer.commit(message=msg)
                continue

            try:
                raw = msg.value().decode("utf-8")
                record = json.loads(raw)
                if dyn_mapping:
                    doc_dict = _dynamic_transform(record, dyn_mapping)
                else:
                    doc_dict = transformer(record, ctx)

                existing = None
                if doc_dict.get("name"):
                    existing = frappe.db.exists(doc_dict["doctype"], doc_dict["name"])

                if existing:
                    doc = frappe.get_doc(doc_dict["doctype"], existing)
                    doc.update(doc_dict)
                    doc.save(ignore_permissions=True)
                else:
                    doc = frappe.get_doc(doc_dict)
                    doc.insert(ignore_permissions=True)

                frappe.db.commit()

                entity_id = doc_dict.get("name") or getattr(doc, "name", "") or record.get("id", "")
                _log_sync(
                    topic=topic,
                    partition=msg.partition(),
                    offset=msg.offset(),
                    entity_type=doc_dict.get("doctype", ""),
                    entity_id=entity_id,
                    status="Success",
                    raw_payload=raw,
                )
                consumer.commit(message=msg)
                print(f"[OK] {topic} | {doc_dict['doctype']} | {entity_id}")
                processed += 1

            except Exception:
                err = traceback.format_exc()
                print(f"[FAIL] {topic} | {err[:300]}")
                _log_sync(
                    topic=topic,
                    partition=msg.partition(),
                    offset=msg.offset(),
                    entity_type="",
                    entity_id="",
                    status="Failed",
                    error_message=err,
                    raw_payload=msg.value().decode("utf-8"),
                )
                _publish_dlq(bootstrap_servers=bootstrap_servers, original_msg=msg, error=err)
                consumer.commit(message=msg)

    finally:
        consumer.close()
        print(f"\n[Kafka Batch] Done. Processed {processed} messages.")


def _log_sync(topic, partition, offset, entity_type, entity_id,
              status, raw_payload="", error_message=""):
    try:
        frappe.get_doc({
            "doctype": "Kafka Sync Log",
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "entity_type": entity_type,
            "entity_id": entity_id,
            "status": status,
            "error_message": error_message,
            "raw_payload": raw_payload[:2000],
            "processed_at": frappe.utils.now(),
        }).insert(ignore_permissions=True)
        frappe.db.commit()
    except Exception:
        frappe.logger("kafka_consumer").error(
            f"Failed to write sync log: {traceback.format_exc()}"
        )


def _publish_dlq(bootstrap_servers, original_msg, error):
    try:
        p = Producer({"bootstrap.servers": bootstrap_servers})
        payload = json.dumps({
            "original_topic": original_msg.topic(),
            "original_value": original_msg.value().decode("utf-8"),
            "error": error,
        })
        p.produce("erp.dlq", key=original_msg.key(), value=payload)
        p.flush()
    except Exception:
        frappe.logger("kafka_consumer").error(
            f"Failed to publish DLQ: {traceback.format_exc()}"
        )
