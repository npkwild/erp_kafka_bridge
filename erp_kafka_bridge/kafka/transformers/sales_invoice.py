def transform_invoice(record: dict, ctx: dict) -> dict:
    """
    ctx keys (all come from Kafka Bridge Config — no hardcoded values):
      company, selling_price_list, income_account, cost_center, debit_to
    """
    company = ctx["company"]
    income_account = ctx["income_account"]
    cost_center = ctx["cost_center"]
    debit_to = ctx["debit_to"]
    selling_price_list = ctx["selling_price_list"]
    currency = record.get("CURRENCY") or "INR"

    items = []
    for line in record.get("lines", []):
        qty = line.get("QTY") or 1
        rate = line.get("UNIT_PRICE") or 0
        amount = round(qty * rate, 2)
        items.append({
            "doctype": "Sales Invoice Item",
            "item_code": line.get("ITEM_CODE"),
            "qty": qty,
            "rate": rate,
            "amount": amount,
            "uom": line.get("UOM") or "Nos",
            "conversion_factor": 1.0,
            "base_rate": rate,
            "base_amount": amount,
            "income_account": income_account,
            "cost_center": cost_center,
        })

    grand_total = round(sum(i["amount"] for i in items), 2)

    return {
        "doctype": "Sales Invoice",
        "naming_series": "ACC-SINV-.YYYY.-",
        "company": company,
        "customer": record.get("CUST_CODE"),
        "posting_date": record.get("INV_DATE"),
        "due_date": record.get("DUE_DATE") or record.get("INV_DATE"),
        "currency": currency,
        "conversion_rate": 1.0,
        "selling_price_list": selling_price_list,
        "price_list_currency": currency,
        "plc_conversion_rate": 1.0,
        "debit_to": debit_to,
        "items": items,
        "grand_total": grand_total,
        "base_grand_total": grand_total,
        "base_net_total": grand_total,
    }
