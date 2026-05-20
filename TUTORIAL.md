# ERP Kafka Bridge — Tutorial & Debugging Guide

> **App:** `erp_kafka_bridge` · **Site:** `kalyan.com` · **Bench:** `/home/npk/frappe-bench/`

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [How DB → Kafka Works (Producer)](#2-how-db--kafka-works-producer)
3. [How Kafka → ERPNext Works (Consumer)](#3-how-kafka--erpnext-works-consumer)
4. [How to Map a New DB Table to ERPNext](#4-how-to-map-a-new-db-table-to-erpnext)
5. [Configuration Reference](#5-configuration-reference)
6. [Running the Test Scenario](#6-running-the-test-scenario)
7. [Manual Debugging — One Record at a Time](#7-manual-debugging--one-record-at-a-time)
8. [Common Errors and Fixes](#8-common-errors-and-fixes)

---

## 1. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│  Source System (any DB)                                         │
│  local_erp.db (SQLite)                                          │
│  ┌──────────┐  ┌───────┐  ┌──────────────┐                     │
│  │customers │  │ items │  │   invoices   │                     │
│  └────┬─────┘  └───┬───┘  └──────┬───────┘                     │
└───────┼────────────┼─────────────┼───────────────────────────── ┘
        │            │             │
        ▼            ▼             ▼
┌────────────────────────────────────────────────────────────────┐
│  db_producer.py   (scripts/db_producer.py)                     │
│  Reads rows → serialises to JSON → publishes to Kafka          │
└────────────────────┬───────────────────────────────────────────┘
                     │
        ┌────────────▼────────────┐
        │   Apache Kafka          │   localhost:9092
        │  ┌─────────────────┐   │
        │  │ erp.masters.    │   │
        │  │   customer      │   │
        │  ├─────────────────┤   │
        │  │ erp.masters.    │   │
        │  │   item          │   │
        │  ├─────────────────┤   │
        │  │ erp.sales_      │   │
        │  │   invoices      │   │
        │  ├─────────────────┤   │
        │  │ erp.dlq         │   │  ← failed messages go here
        │  └─────────────────┘   │
        └────────────┬────────────┘
                     │
┌────────────────────▼───────────────────────────────────────────┐
│  consumer.py   (kafka/consumer.py)                             │
│  bench --site kalyan.com kafka-worker                          │
│                                                                │
│  for each message:                                             │
│    1. pick transformer by topic                                │
│    2. call transformer(record, ctx)  → ERPNext doc dict        │
│    3. frappe.get_doc(dict).insert() or .save()                 │
│    4. write Kafka Sync Log entry                               │
└────────────────────┬───────────────────────────────────────────┘
                     │
        ┌────────────▼────────────┐
        │  ERPNext (kalyan.com)   │
        │  ┌──────────────────┐   │
        │  │ Customer         │   │
        │  ├──────────────────┤   │
        │  │ Item             │   │
        │  ├──────────────────┤   │
        │  │ Sales Invoice    │   │
        │  ├──────────────────┤   │
        │  │ Kafka Sync Log   │   │  ← audit trail
        │  └──────────────────┘   │
        └─────────────────────────┘
```

**Key principle:** The producer and consumer are completely decoupled. The producer knows nothing about ERPNext. The consumer knows nothing about the source DB. Kafka is the contract between them.

---

## 2. How DB → Kafka Works (Producer)

### File: `scripts/db_producer.py`

The producer has three responsibilities:

**Step 1 — Connect to the source DB**
```python
conn = sqlite3.connect("local_erp.db")   # swap for psycopg2, cx_Oracle, etc.
```

**Step 2 — Read rows and shape them into a canonical JSON format**

The shape is the "contract" — the consumer expects exactly these field names (uppercase by Oracle convention):
```python
# Customer shape
{
    "CUST_CODE":  "CUST-0001",
    "CUST_NAME":  "Kalyan Industries Ltd",
    "IS_COMPANY": True,
    "CUST_GROUP": "Wholesale",
    "TERRITORY":  "India",
    "MOBILE":     "9876543210",
    "EMAIL":      "kalyan@example.com"
}

# Item shape
{
    "ITEM_CODE":     "ITEM-0001",
    "ITEM_NAME":     "Copper Wire 2.5mm",
    "ITEM_GROUP":    "Products",
    "UOM":           "Kg",
    "IS_STOCK_ITEM": True,
    "STANDARD_RATE": 450.00,
    "DESCRIPTION":   "Electrical copper wire 2.5mm"
}

# Sales Invoice shape
{
    "id":       "<uuid>",
    "INV_DATE": "2026-04-15",
    "DUE_DATE": "2026-05-15",
    "CUST_CODE": "CUST-0001",
    "CURRENCY": "INR",
    "lines": [
        { "ITEM_CODE": "ITEM-0001", "QTY": 10, "UNIT_PRICE": 450.00 }
    ]
}
```

**Step 3 — Publish to Kafka topic**
```python
producer.produce(
    topic,
    key=str(key).encode(),        # CUST_CODE, ITEM_CODE, or invoice UUID
    value=json.dumps(payload).encode(),
)
producer.flush()
```

### Why publish customers first, then items, then invoices?

Sales Invoice in ERPNext requires both the `Customer` and the `Item` to already exist in the DB. If an invoice arrives before its customer is created, it will fail validation. **Always publish masters before transactions.**

### Using a different database

Replace SQLite with any DB by swapping the connection:

```python
# PostgreSQL
import psycopg2
conn = psycopg2.connect("host=localhost dbname=erp user=postgres password=...")

# MySQL / MariaDB
import mysql.connector
conn = mysql.connector.connect(host="localhost", database="erp", user="root", password="...")

# Oracle
import cx_Oracle
conn = cx_Oracle.connect("user/password@localhost:1521/ORCL")
```

The rest of the producer code stays the same — just change the SQL queries to match your schema.

---

## 3. How Kafka → ERPNext Works (Consumer)

### File: `erp_kafka_bridge/kafka/consumer.py`

**Startup sequence:**

```
bench --site kalyan.com kafka-worker
    │
    ├─ _load_config()
    │     reads Kafka Bridge Config (Single doctype)
    │     builds ctx = {company, income_account, cost_center, debit_to, selling_price_list}
    │
    ├─ Consumer({"bootstrap.servers": ..., "group.id": ...})
    │
    └─ consumer.subscribe([topics from Kafka Topic Config child table])
```

**Per-message loop:**

```
msg = consumer.poll(timeout=1.0)
    │
    ├─ topic = msg.topic()
    ├─ transformer = TRANSFORMER_MAP[topic]   # e.g. transform_customer
    │
    ├─ record = json.loads(msg.value())
    ├─ doc_dict = transformer(record, ctx)    # convert to ERPNext fields
    │
    ├─ if doc_dict["name"] already exists in ERPNext → doc.save()   (update)
    │  else → doc.insert()                                          (create)
    │
    ├─ _log_sync(status="Success")    ← writes Kafka Sync Log
    └─ consumer.commit(message=msg)   ← marks offset as processed
```

**If anything fails:**

```
except Exception:
    _log_sync(status="Failed", error_message=traceback)
    _publish_dlq(original_msg, error)   ← republishes to erp.dlq topic
    consumer.commit(message=msg)         ← still commits so we move forward
```

The failed message is NOT lost — it is in the `erp.dlq` topic and also in the `Kafka Sync Log` with the full traceback.

### The TRANSFORMER_MAP

This is how the consumer knows which transformer to call for each topic:

```python
# consumer.py
TRANSFORMER_MAP = {
    "erp.masters.customer":  transform_customer,
    "erp.masters.item":      transform_item,
    "erp.sales_invoices":    transform_invoice,
}
```

To add a new entity (e.g. Supplier), you:
1. Add a transformer function
2. Add it to `TRANSFORMER_MAP`
3. Add the topic to Kafka Bridge Config

---

## 4. How to Map a New DB Table to ERPNext

This is the most important concept. Follow these 5 steps every time you add a new entity.

### Step 1 — Understand what ERPNext requires

Open the Frappe desk → search for the DocType → check required fields (marked with red asterisk).

Or run this in bench console:
```python
import frappe
meta = frappe.get_meta("Supplier")
required = [(f.fieldname, f.fieldtype, f.options) for f in meta.fields if f.reqd]
print(required)
```

Also check valid values for Link fields:
```python
# Example: check valid Supplier Groups
frappe.db.get_all("Supplier Group", fields=["name"])
```

### Step 2 — Write the transformer

Create `erp_kafka_bridge/kafka/transformers/supplier.py`:

```python
def transform_supplier(record: dict, _ctx: dict) -> dict:
    """
    Maps Oracle V1 supplier record → ERPNext Supplier doctype.

    record keys expected (your source DB column names):
      SUPP_CODE, SUPP_NAME, SUPP_GROUP, COUNTRY
    """
    return {
        "doctype": "Supplier",
        "name": record.get("SUPP_CODE"),
        "supplier_name": record.get("SUPP_NAME"),
        "supplier_group": record.get("SUPP_GROUP") or "All Supplier Groups",
        "country": record.get("COUNTRY") or "India",
    }
```

**Rules for writing a transformer:**
- `doctype` — always the exact ERPNext DocType name
- `name` — if set, triggers update-if-exists logic; omit for auto-named docs (Sales Invoice)
- All Link fields must contain values that EXIST in ERPNext (use fallbacks)
- For child tables (Invoice lines), include `"doctype": "Child DocType Name"` in each row

### Step 3 — Register in TRANSFORMER_MAP

In `consumer.py`:
```python
from erp_kafka_bridge.kafka.transformers.supplier import transform_supplier

TRANSFORMER_MAP = {
    "erp.masters.customer":  transform_customer,
    "erp.masters.item":      transform_item,
    "erp.sales_invoices":    transform_invoice,
    "erp.masters.supplier":  transform_supplier,   # ← add here
}
```

### Step 4 — Add the topic to Kafka Bridge Config

In Frappe desk → Kafka Bridge Config → Topics table → add row:
- Topic Name: `erp.masters.supplier`
- Is Enabled: ✓

Or via bench execute:
```python
import frappe
doc = frappe.get_doc({
    "doctype": "Kafka Topic Config",
    "parenttype": "Kafka Bridge Config",
    "parentfield": "topics",
    "parent": "Kafka Bridge Config",
    "topic_name": "erp.masters.supplier",
    "is_enabled": 1,
})
doc.insert(ignore_permissions=True)
frappe.db.commit()
```

### Step 5 — Add a publish function to db_producer.py

```python
def publish_suppliers(conn, producer):
    rows = conn.execute(
        "SELECT supp_code, supp_name, supp_group, country FROM suppliers"
    ).fetchall()
    for row in rows:
        payload = {
            "SUPP_CODE":  row[0],
            "SUPP_NAME":  row[1],
            "SUPP_GROUP": row[2],
            "COUNTRY":    row[3],
        }
        publish(producer, "erp.masters.supplier", row[0], payload)
```

---

## 5. Configuration Reference

### Kafka Bridge Config (Single DocType — one record for the whole site)

Open: Frappe Desk → search "Kafka Bridge Config"

| Field | Value | Purpose |
|---|---|---|
| Bootstrap Servers | `localhost:9092` | Kafka broker address |
| Schema Registry URL | `http://localhost:8081` | Schema Registry (optional) |
| Consumer Group ID | `erpnext-consumer` | Kafka consumer group |
| Is Active | ✓ | Enable/disable consumer |
| **Company** | `Kalyan Jewellers` | Used in Sales Invoice `company` field |
| **Selling Price List** | `Standard Selling` | Used in Sales Invoice |
| **Default Income Account** | `Sales - KJ` | Revenue account for invoice lines |
| **Default Cost Center** | `Main - KJ` | Cost center for invoice lines |
| **Debit To** | `Debtors - KJ` | Accounts Receivable account |
| Topics | (child table) | Which topics the consumer subscribes to |

**To update config without restarting the worker:**
Update the values in Frappe desk and restart the worker — config is loaded once at startup.

### Field mapping reference (source DB → ERPNext)

| Source Field | ERPNext Field | Notes |
|---|---|---|
| `CUST_GROUP = "Wholesale"` | `customer_group = "Commercial"` | Mapped in `_GROUP_MAP` |
| `CUST_GROUP = "Retail"` | `customer_group = "Individual"` | Mapped in `_GROUP_MAP` |
| `UOM = "Mtr"` | `stock_uom = "Meter"` | Mapped in `_UOM_MAP` |
| `UOM = "Ltr"` | `stock_uom = "Litre"` | Mapped in `_UOM_MAP` |
| `IS_COMPANY = True` | `customer_type = "Company"` | Boolean → Select |
| `UNIT_PRICE` | `rate` | Sales Invoice item rate |

---

## 6. Running the Test Scenario

### Prerequisites checklist

```bash
# 1. Kafka stack running
cd ~/kafka-local && sudo docker compose ps
# Should show: zookeeper, kafka, schema-registry, kafka-ui — all Up

# 2. Bench running
curl -s -o /dev/null -w "%{http_code}" http://localhost:8002
# Should return: 200

# 3. Kafka Bridge Config set
bench --site kalyan.com execute erp_kafka_bridge.setup_config.check_errors
# Should show: Success: X | Failed: Y
```

### Full run (all at once)

**Terminal 1 — Consumer:**
```bash
cd /home/npk/frappe-bench
bench --site kalyan.com kafka-worker
# Wait for: [Kafka Worker] Company: Kalyan Jewellers | Topics: [...]
```

**Terminal 2 — Re-seed DB and publish:**
```bash
cd /home/npk/frappe-bench

# Reset the DB (creates fresh data, resets published=0)
env/bin/python3 apps/erp_kafka_bridge/scripts/seed_db.py

# Publish: customers → items → invoices
env/bin/python3 apps/erp_kafka_bridge/scripts/db_producer.py
```

**Expected output in Terminal 1:**
```
[OK] erp.masters.customer | Customer | CUST-0001
[OK] erp.masters.customer | Customer | CUST-0002
...
[OK] erp.masters.item | Item | ITEM-0001
...
[OK] erp.sales_invoices | Sales Invoice | ACC-SINV-2026-00001
...
```

### Publish only one type

```bash
# Only customers
env/bin/python3 apps/erp_kafka_bridge/scripts/db_producer.py --only customers

# Only items
env/bin/python3 apps/erp_kafka_bridge/scripts/db_producer.py --only items

# Only invoices
env/bin/python3 apps/erp_kafka_bridge/scripts/db_producer.py --only invoices

# Use a different DB file
env/bin/python3 apps/erp_kafka_bridge/scripts/db_producer.py --db /path/to/other.db
```

---

## 7. Manual Debugging — One Record at a Time

When the consumer shows `[FAIL]`, use this workflow to diagnose and fix each record individually.

### Step 1 — Check the Sync Log

```bash
bench --site kalyan.com execute erp_kafka_bridge.setup_config.check_errors
```

Output example:
```
Success: 12 | Failed: 3

--- Failure #1 | Topic: erp.masters.customer ---
frappe.exceptions.LinkValidationError: "Wholesale" is not a valid Customer Group

--- Failure #2 | Topic: erp.sales_invoices ---
frappe.exceptions.ValidationError: Customer CUST-0042 does not exist
```

Or check in Frappe Desk: search "Kafka Sync Log" → filter Status = Failed.

### Step 2 — Test a Customer record manually

Open bench console and replay the exact payload:

```bash
bench --site kalyan.com console
```

```python
import frappe, json
from erp_kafka_bridge.kafka.transformers.customer import transform_customer

# Paste the raw payload from the Kafka Sync Log
raw = '{"CUST_CODE": "CUST-0001", "CUST_NAME": "Kalyan Industries", "IS_COMPANY": true, "CUST_GROUP": "Wholesale", "TERRITORY": "India", "MOBILE": "9876543210", "EMAIL": "kalyan@example.com"}'

record = json.loads(raw)
ctx = {}  # customer transformer ignores ctx

# Step A: see what the transformer produces
doc_dict = transform_customer(record, ctx)
print(doc_dict)
# Verify: customer_group should be "Commercial" (not "Wholesale")
# Verify: territory should be "India"

# Step B: check if the customer already exists
print("Exists:", frappe.db.exists("Customer", doc_dict["name"]))

# Step C: try inserting
doc = frappe.get_doc(doc_dict)
doc.insert(ignore_permissions=True)
frappe.db.commit()
print("Created:", doc.name)
```

**Common Customer errors:**

| Error | Cause | Fix |
|---|---|---|
| `LinkValidationError: "Wholesale" is not valid Customer Group` | Group name not in ERPNext | Add mapping to `_GROUP_MAP` in `customer.py` |
| `LinkValidationError: "Karnataka" is not valid Territory` | Territory doesn't exist | Create Territory in ERPNext or fallback to "All Territories" |
| `DuplicateEntryError` | Customer already exists | Check `frappe.db.exists()` first — consumer handles this via update |

### Step 3 — Test an Item record manually

```bash
bench --site kalyan.com console
```

```python
import frappe, json
from erp_kafka_bridge.kafka.transformers.item import transform_item

raw = '{"ITEM_CODE": "ITEM-0001", "ITEM_NAME": "Copper Wire 2.5mm", "ITEM_GROUP": "Products", "UOM": "Kg", "IS_STOCK_ITEM": true, "STANDARD_RATE": 450.0, "DESCRIPTION": "Electrical copper wire"}'

record = json.loads(raw)
doc_dict = transform_item(record, {})
print(doc_dict)
# Verify: stock_uom should be "Kg" (not "KG" or "kg")

# Check that item_group exists
print("Item Group exists:", frappe.db.exists("Item Group", doc_dict["item_group"]))
# Check that stock_uom exists
print("UOM exists:", frappe.db.exists("UOM", doc_dict["stock_uom"]))

doc = frappe.get_doc(doc_dict)
doc.insert(ignore_permissions=True)
frappe.db.commit()
print("Created:", doc.name)
```

**Common Item errors:**

| Error | Cause | Fix |
|---|---|---|
| `LinkValidationError: "Mtr" is not valid UOM` | UOM name wrong | Add mapping to `_UOM_MAP` in `item.py` |
| `LinkValidationError: "Electronics" is not valid Item Group` | Item Group doesn't exist | Create it in ERPNext or use "All Item Groups" fallback |
| `MandatoryError: stock_uom` | UOM field empty | Ensure UOM fallback is "Nos" |

### Step 4 — Test a Sales Invoice record manually

Sales Invoice is the most complex. Test it last, after customers and items are confirmed working.

```bash
bench --site kalyan.com console
```

```python
import frappe, json
from erp_kafka_bridge.kafka.transformers.sales_invoice import transform_invoice

raw = '{"id": "test-001", "INV_DATE": "2026-04-15", "DUE_DATE": "2026-05-15", "CUST_CODE": "CUST-0001", "CURRENCY": "INR", "lines": [{"ITEM_CODE": "ITEM-0001", "QTY": 5, "UNIT_PRICE": 450.0}]}'

record = json.loads(raw)

# ctx comes from Kafka Bridge Config — set it manually here
ctx = {
    "company":            "Kalyan Jewellers",
    "selling_price_list": "Standard Selling",
    "income_account":     "Sales - KJ",
    "cost_center":        "Main - KJ",
    "debit_to":           "Debtors - KJ",
}

# Step A: see the transformed doc
doc_dict = transform_invoice(record, ctx)
print(json.dumps(doc_dict, indent=2))

# Step B: verify customer exists
print("Customer exists:", frappe.db.exists("Customer", doc_dict["customer"]))

# Step C: verify each item exists
for item in doc_dict["items"]:
    print(f"Item {item['item_code']} exists:", frappe.db.exists("Item", item["item_code"]))

# Step D: verify accounts exist
print("Income account exists:", frappe.db.exists("Account", ctx["income_account"]))
print("Debit to exists:", frappe.db.exists("Account", ctx["debit_to"]))
print("Cost center exists:", frappe.db.exists("Cost Center", ctx["cost_center"]))

# Step E: try inserting
doc = frappe.get_doc(doc_dict)
doc.insert(ignore_permissions=True)
frappe.db.commit()
print("Created:", doc.name)
```

**Common Sales Invoice errors:**

| Error | Cause | Fix |
|---|---|---|
| `ValidationError: Customer CUST-0001 does not exist` | Invoice arrived before customer | Publish customers first, then invoices |
| `LinkValidationError: "Sales - KJ" is not valid Account` | Income account wrong | Check `frappe.db.get_all("Account", filters={"company": "Kalyan Jewellers", "account_type": "Income Account"})` |
| `ValidationError: Debtors - KJ is not a Receivable account` | Wrong `debit_to` account | Use `default_receivable_account` from Company doctype |
| `MandatoryError: item_name` | Item code exists but Frappe can't fetch item_name | Set `item_name` explicitly in the transformer's item dict |
| `ValidationError: Row #1: UOM Nos not found in conversion table` | Item has no UOM conversion | Set `conversion_factor: 1.0` in the item line (already done) |

### Step 5 — Republish a single record from the DB

If you fixed a transformer and want to re-test one specific record without re-seeding:

```bash
bench --site kalyan.com console
```

```python
import sqlite3, json
from confluent_kafka import Producer

conn = sqlite3.connect("/home/npk/frappe-bench/local_erp.db")
producer = Producer({"bootstrap.servers": "localhost:9092"})

# Republish one specific customer
row = conn.execute("SELECT * FROM customers WHERE cust_code = 'CUST-0001'").fetchone()
payload = {"CUST_CODE": row[0], "CUST_NAME": row[1], "IS_COMPANY": bool(row[2]),
           "CUST_GROUP": row[3], "TERRITORY": row[4], "MOBILE": row[5], "EMAIL": row[6]}
producer.produce("erp.masters.customer", key=b"CUST-0001", value=json.dumps(payload).encode())
producer.flush()
print("Sent")
```

### Step 6 — Reset consumer offset to replay all messages

If you want to replay ALL messages from the beginning (useful after fixing a transformer):

```bash
# Stop the consumer (Ctrl+C)

# Reset offset to earliest for all three topics at once
cd ~/kafka-local
sudo docker compose exec kafka \
  bash -c "kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --group erpnext-consumer \
    --topic erp.masters.customer:0 \
    --reset-offsets --to-earliest --execute"

sudo docker compose exec kafka \
  bash -c "kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --group erpnext-consumer \
    --topic erp.masters.item:0 \
    --reset-offsets --to-earliest --execute"

sudo docker compose exec kafka \
  bash -c "kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --group erpnext-consumer \
    --topic erp.sales_invoices:0 \
    --reset-offsets --to-earliest --execute"

# Now restart the consumer — it will replay from message #1
cd /home/npk/frappe-bench
bench --site kalyan.com kafka-worker
```

---

## 8. Common Errors and Fixes

### Kafka / Docker errors

| Error | Cause | Fix |
|---|---|---|
| `KafkaError: Failed to resolve "localhost:9092"` | Kafka not running | `cd ~/kafka-local && sudo docker compose up -d` |
| `KafkaError: Topic erp.masters.customer not found` | Topic not created yet | Topics are auto-created with `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"` |
| `NoBrokersAvailable` | Bootstrap server wrong | Check `bootstrap_servers` in Kafka Bridge Config |

### ERPNext / Frappe errors

| Error | Cause | Fix |
|---|---|---|
| `ImportError: Kafka Bridge Config` | Doctype not in DB | Run `bench --site kalyan.com import-doc <path-to-json>` |
| `DoesNotExistError: Kafka Bridge Config` | Single record not created | Run `bench execute erp_kafka_bridge.setup_config.set_defaults` |
| `LinkValidationError: X not in Y` | Foreign key value doesn't exist in ERPNext | Add a mapping/fallback in the transformer |
| `CannotCreateStandardDoctypeError` | Developer mode off | `bench --site kalyan.com set-config developer_mode 1` |
| `MandatoryError: field_name` | Required field missing from transformer output | Add the field to the transformer return dict |

### Debugging commands quick reference

```bash
# Check failed logs
bench --site kalyan.com execute erp_kafka_bridge.setup_config.check_errors

# Check Kafka consumer group offsets
cd ~/kafka-local && sudo docker compose exec kafka \
  bash -c "kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group erpnext-consumer --describe"

# Watch live Kafka messages on a topic
sudo docker compose exec kafka \
  bash -c "kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic erp.masters.customer --from-beginning"

# Check if a doctype/record exists
bench --site kalyan.com console
>>> frappe.db.exists("Customer", "CUST-0001")

# Manually verify all config values
bench --site kalyan.com execute erp_kafka_bridge.setup_config.set_defaults

# Clear Kafka Sync Logs (fresh start for testing)
bench --site kalyan.com console
>>> frappe.db.delete("Kafka Sync Log", {})
>>> frappe.db.commit()
```

---

## Project File Reference

```
erp_kafka_bridge/
├── erp_kafka_bridge/
│   ├── kafka/
│   │   ├── consumer.py              # Main Kafka consumer loop
│   │   ├── producer_mock.py         # Random data mock (no DB needed)
│   │   └── transformers/
│   │       ├── customer.py          # Oracle → ERPNext Customer
│   │       ├── item.py              # Oracle → ERPNext Item
│   │       └── sales_invoice.py     # Oracle → ERPNext Sales Invoice
│   ├── erp_kafka_bridge/
│   │   └── doctype/
│   │       ├── kafka_bridge_config/ # Config Single doctype
│   │       ├── kafka_topic_config/  # Topics child table
│   │       └── kafka_sync_log/      # Audit log doctype
│   ├── www/
│   │   ├── kafka-dashboard.html     # Vue SPA mount point
│   │   └── kafka-dashboard.py       # Page context
│   └── api.py                       # Whitelisted API for dashboard
├── frontend/                        # Vue 3 + Vite source
├── scripts/
│   ├── seed_db.py                   # Creates + populates local_erp.db
│   └── db_producer.py               # Reads DB → publishes to Kafka
└── TUTORIAL.md                      # This file
```
