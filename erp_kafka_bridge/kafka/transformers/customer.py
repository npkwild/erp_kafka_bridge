# Maps source customer group names → ERPNext Customer Group names
_GROUP_MAP = {
    "wholesale": "Commercial",
    "retail": "Individual",
    "government": "Government",
    "non profit": "Non Profit",
    "nonprofit": "Non Profit",
}


def transform_customer(record: dict, _ctx: dict) -> dict:
    raw_group = (record.get("CUST_GROUP") or "").strip().lower()
    customer_group = _GROUP_MAP.get(raw_group) or record.get("CUST_GROUP") or "All Customer Groups"

    # Validate territory: ERPNext ships with "India" and "All Territories"
    territory = record.get("TERRITORY") or "All Territories"

    return {
        "doctype": "Customer",
        "name": record.get("CUST_CODE"),
        "customer_name": record.get("CUST_NAME") or record.get("CUST_CODE"),
        "customer_type": "Company" if record.get("IS_COMPANY") else "Individual",
        "customer_group": customer_group,
        "territory": territory,
        "mobile_no": record.get("MOBILE"),
        "email_id": record.get("EMAIL"),
    }
