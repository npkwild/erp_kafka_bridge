import frappe
from frappe.model.document import Document


class DBTableMapping(Document):
    pass


def get_active_mappings(db_source=None):
    """Return all enabled DB Table Mapping docs, optionally filtered by db_source."""
    filters = {"is_enabled": 1}
    if db_source:
        filters["db_source"] = db_source
    names = frappe.get_all("DB Table Mapping", filters=filters, pluck="name")
    return [frappe.get_doc("DB Table Mapping", n) for n in names]


def get_mapping_for_topic(topic):
    """Return the first enabled DB Table Mapping whose kafka_topic matches, or None."""
    names = frappe.get_all(
        "DB Table Mapping",
        filters={"kafka_topic": topic, "is_enabled": 1},
        pluck="name",
        limit=1,
    )
    if names:
        return frappe.get_doc("DB Table Mapping", names[0])
    return None
