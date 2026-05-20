import frappe


def set_defaults():
    """Set Kafka Bridge Config defaults for Kalyan Jewellers."""
    fields = {
        "company": "Kalyan Jewellers",
        "selling_price_list": "Standard Selling",
        "income_account": "Sales - KJ",
        "cost_center": "Main - KJ",
        "debit_to": "Debtors - KJ",
    }
    for k, v in fields.items():
        frappe.db.set_single_value("Kafka Bridge Config", k, v)
    frappe.db.commit()
    for f in ["bootstrap_servers", "consumer_group_id", "is_active",
              "company", "selling_price_list", "income_account", "cost_center", "debit_to"]:
        print(f"{f}: {frappe.db.get_single_value('Kafka Bridge Config', f)}")


def check_errors():
    """Print failed Kafka Sync Log entries."""
    logs = frappe.db.get_all("Kafka Sync Log",
        filters={"status": "Failed"},
        fields=["topic", "entity_type", "error_message", "raw_payload", "processed_at"],
        order_by="creation desc", limit=20)

    success = frappe.db.count("Kafka Sync Log", {"status": "Success"})
    failed  = frappe.db.count("Kafka Sync Log", {"status": "Failed"})
    print(f"Success: {success} | Failed: {failed}\n")

    for i, l in enumerate(logs, 1):
        print(f"--- Failure #{i} | Topic: {l.topic} ---")
        print((l.error_message or "no error message")[:500])
        print()


def seed_db_source_config():
    """Create a sample DB Source Config + DB Table Mapping for local_erp.db."""
    if not frappe.db.exists("DB Source Config", "Local SQLite"):
        doc = frappe.get_doc({
            "doctype": "DB Source Config",
            "connection_name": "Local SQLite",
            "db_type": "SQLite",
            "database_name": "/home/npk/frappe-bench/local_erp.db",
            "is_active": 1,
        })
        doc.insert(ignore_permissions=True)
        frappe.db.commit()
        print("Created: DB Source Config → Local SQLite")
    else:
        print("Already exists: DB Source Config → Local SQLite")

    if not frappe.db.exists("DB Table Mapping", "Items - Local SQLite"):
        doc = frappe.get_doc({
            "doctype": "DB Table Mapping",
            "mapping_name": "Items - Local SQLite",
            "db_source": "Local SQLite",
            "source_table": "items",
            "primary_key_column": "item_code",
            "kafka_topic": "erp.masters.item",
            "target_doctype": "Item",
            "name_target_field": "item_code",
            "is_enabled": 1,
            "field_mappings": [
                {"source_column": "item_code",   "target_field": "item_code",   "transform_type": "Direct"},
                {"source_column": "item_code",   "target_field": "name",        "transform_type": "Direct"},
                {"source_column": "item_name",   "target_field": "item_name",   "transform_type": "Direct"},
                {"source_column": "item_group",  "target_field": "item_group",  "transform_type": "Direct"},
                {"source_column": "uom",         "target_field": "stock_uom",   "transform_type": "Value Map",
                 "value_map_json": '{"Mtr": "Meter", "mtr": "Meter", "Ltr": "Litre", "Kg": "Kg", "Nos": "Nos", "Pcs": "Nos"}'},
                {"source_column": "standard_rate","target_field": "standard_rate","transform_type": "Direct"},
                {"source_column": "description", "target_field": "description", "transform_type": "Direct"},
            ],
        })
        doc.insert(ignore_permissions=True)
        frappe.db.commit()
        print("Created: DB Table Mapping → Items - Local SQLite")
    else:
        print("Already exists: DB Table Mapping → Items - Local SQLite")

    print("\nDone. Open ERPNext → ERP Kafka Bridge → DB Source Config to see your config.")
