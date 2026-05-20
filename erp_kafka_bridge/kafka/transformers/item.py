# Maps source UOM names → ERPNext UOM names
_UOM_MAP = {
    "mtr": "Meter",
    "meter": "Meter",
    "ltr": "Litre",
    "litre": "Litre",
    "liter": "Litre",
    "kg": "Kg",
    "nos": "Nos",
    "unit": "Unit",
    "pcs": "Nos",
    "piece": "Nos",
    "box": "Box",
    "set": "Set",
}


def transform_item(record: dict, _ctx: dict) -> dict:
    raw_uom = (record.get("UOM") or "Nos").strip().lower()
    stock_uom = _UOM_MAP.get(raw_uom) or record.get("UOM") or "Nos"

    return {
        "doctype": "Item",
        "name": record.get("ITEM_CODE"),
        "item_code": record.get("ITEM_CODE"),
        "item_name": record.get("ITEM_NAME") or record.get("ITEM_CODE"),
        "item_group": record.get("ITEM_GROUP") or "All Item Groups",
        "stock_uom": stock_uom,
        "is_stock_item": 1 if record.get("IS_STOCK_ITEM", True) else 0,
        "description": record.get("DESCRIPTION") or record.get("ITEM_NAME"),
        "standard_rate": record.get("STANDARD_RATE") or 0,
    }
