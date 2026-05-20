import frappe
from frappe import _


@frappe.whitelist()
def get_dashboard_stats():
    today = frappe.utils.today()
    return {
        "processed_today": frappe.db.count(
            "Kafka Sync Log", {"status": "Success", "processed_at": [">=", today]}
        ),
        "failed_total": frappe.db.count("Kafka Sync Log", {"status": "Failed"}),
        "dlq_pending": frappe.db.count("Kafka Sync Log", {"status": "Retrying"}),
        "total_all_time": frappe.db.count("Kafka Sync Log"),
    }


@frappe.whitelist()
def get_recent_logs(limit=50, status=None):
    filters = {}
    if status:
        filters["status"] = status
    return frappe.get_all(
        "Kafka Sync Log",
        fields=[
            "name", "topic", "entity_type", "entity_id",
            "status", "processed_at", "error_message", "partition", "offset"
        ],
        filters=filters,
        order_by="processed_at desc",
        limit=int(limit),
    )


@frappe.whitelist()
def get_topic_stats():
    result = frappe.db.sql("""
        SELECT topic,
               COUNT(*) as total,
               SUM(CASE WHEN status='Success' THEN 1 ELSE 0 END) as success,
               SUM(CASE WHEN status='Failed' THEN 1 ELSE 0 END) as failed,
               MAX(processed_at) as last_processed
        FROM `tabKafka Sync Log`
        GROUP BY topic
        ORDER BY total DESC
    """, as_dict=True)
    return result


@frappe.whitelist()
def retry_failed_log(log_name):
    log = frappe.get_doc("Kafka Sync Log", log_name)
    if not log.raw_payload:
        frappe.throw(_("No raw payload available to retry"))

    import json
    from erp_kafka_bridge.kafka.consumer import TRANSFORMER_MAP

    transformer = TRANSFORMER_MAP.get(log.topic)
    if not transformer:
        frappe.throw(_(f"No transformer registered for topic: {log.topic}"))

    try:
        record = json.loads(log.raw_payload)
        doc_dict = transformer(record)
        frappe.get_doc(doc_dict).insert(ignore_permissions=True)
        frappe.db.commit()
        frappe.db.set_value("Kafka Sync Log", log_name, "status", "Success")
        frappe.db.commit()
        return {"success": True, "message": "Retried successfully"}
    except Exception as e:
        return {"success": False, "message": str(e)}


@frappe.whitelist()
def get_kafka_config():
    config = frappe.get_single("Kafka Bridge Config")
    return {
        "bootstrap_servers": config.bootstrap_servers,
        "schema_registry_url": config.schema_registry_url,
        "consumer_group_id": config.consumer_group_id,
        "is_active": config.is_active,
        "topics": [
            {"topic_name": r.topic_name, "entity_type": r.entity_type, "is_enabled": r.is_enabled}
            for r in config.get("topics", [])
        ],
    }
