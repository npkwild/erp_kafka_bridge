# ERP Kafka Bridge — Complete Technical Walkthrough

> **Covers**: DB Connection setup → Doctype schema → Field-level mapping →
> Kafka configuration → Producer → Consumer → ERPNext document creation.
>
> Built on: Frappe/ERPNext · confluent-kafka-python · SQLite / MySQL / PostgreSQL / MSSQL

---

## Table of Contents

1. [System Architecture](#1-system-architecture)
2. [Component Map — What Each Piece Does](#2-component-map)
3. [Step 1 — DB Source Config (DB Connection)](#3-step-1--db-source-config)
4. [Step 2 — DB Table Mapping (Table → DocType)](#4-step-2--db-table-mapping)
5. [Step 3 — DB Field Mapping (Column → Field Transforms)](#5-step-3--db-field-mapping)
6. [Step 4 — Kafka Bridge Config (Kafka Settings)](#6-step-4--kafka-bridge-config)
7. [Step 5 — Dynamic Producer (DB → Kafka)](#7-step-5--dynamic-producer)
8. [Step 6 — Dynamic Consumer (Kafka → ERPNext)](#8-step-6--dynamic-consumer)
9. [End-to-End Demo: Items](#9-end-to-end-demo-items)
10. [Adding a New Mapping (e.g. Customers)](#10-adding-a-new-mapping)
11. [Transform Types Reference](#11-transform-types-reference)
12. [Troubleshooting & Logs](#12-troubleshooting--logs)
13. [File & Folder Reference](#13-file--folder-reference)

---

## 1. System Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          ERP KAFKA BRIDGE — DATA FLOW                       │
└─────────────────────────────────────────────────────────────────────────────┘

 ┌──────────────────┐     SQL SELECT      ┌───────────────────────────────────┐
 │  Source Database │ ──────────────────► │  Dynamic Producer                 │
 │  (SQLite /       │                     │  (dynamic_producer.py)            │
 │   MySQL /        │  fetch_rows()       │                                   │
 │   PostgreSQL /   │ ◄── mark_published  │  1. Load active DB Table Mappings │
 │   MSSQL)         │                     │  2. Connect to source DB          │
 └──────────────────┘                     │  3. SELECT unpublished rows       │
                                          │  4. Build raw payload             │
                                          │  5. producer.produce(topic, msg)  │
                                          └──────────────┬────────────────────┘
                                                         │ JSON message
                                                         │ key = primary key value
                                                         ▼
                                          ┌──────────────────────────────────┐
                                          │          Apache Kafka            │
                                          │  Topic: erp.masters.item         │
                                          │  Topic: erp.masters.customer     │
                                          │  Topic: erp.sales_invoices       │
                                          │  Topic: erp.dlq  (dead letters)  │
                                          └──────────────┬───────────────────┘
                                                         │ consumer.poll()
                                                         ▼
                                          ┌──────────────────────────────────┐
                                          │  Dynamic Consumer                │
                                          │  (consumer.py)                   │
                                          │                                  │
                                          │  1. Resolve topic → mapping      │
                                          │  2. _dynamic_transform(record)   │
                                          │     - Direct copy                │
                                          │     - Value Map translation      │
                                          │     - Constant injection         │
                                          │  3. frappe.get_doc / insert/save │
                                          │  4. Commit offset                │
                                          │  5. Write Kafka Sync Log         │
                                          └──────────────┬───────────────────┘
                                                         │ insert / update
                                                         ▼
                                          ┌──────────────────────────────────┐
                                          │         ERPNext                  │
                                          │  Item Master / Customer /        │
                                          │  Sales Invoice / any DocType     │
                                          └──────────────────────────────────┘

 ┌──────────────────────────────── ERPNext UI (Configuration) ──────────────┐
 │                                                                           │
 │  Kafka Bridge Config ──► bootstrap_servers, group_id, company defaults   │
 │  DB Source Config    ──► Connection details per source database           │
 │  DB Table Mapping    ──► table → topic → doctype, PK column, filter      │
 │  DB Field Mapping    ──► source_column → target_field + transform        │
 │  Kafka Sync Log      ──► Audit trail: Success / Failed per message       │
 │                                                                           │
 └───────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Component Map

| Component | Type | Purpose |
|-----------|------|---------|
| **Kafka Bridge Config** | Single DocType | Global Kafka settings (bootstrap, group_id, company defaults) |
| **DB Source Config** | Standard DocType | One record per source database connection |
| **DB Table Mapping** | Standard DocType | Maps one source table → one Kafka topic → one ERPNext DocType |
| **DB Field Mapping** | Child DocType (table) | One row per column; lives inside DB Table Mapping |
| **Dynamic Producer** | Python script | Reads mappings, queries source DB, publishes to Kafka |
| **Dynamic Consumer** | Python script | Reads Kafka, applies mappings, creates/updates ERPNext docs |
| **Kafka Sync Log** | Standard DocType | Audit log: every message processed (Success or Failed) |

---

## 3. Step 1 — DB Source Config

**Where**: ERPNext → ERP Kafka Bridge → DB Source Config

**Purpose**: Store connection credentials for each external database you want to pull data from. One record per DB.

### Fields

| Field | Type | Notes |
|-------|------|-------|
| Connection Name | Data (autoname) | Unique identifier, e.g. `Local SQLite` |
| Database Type | Select | SQLite / MySQL / PostgreSQL / MSSQL |
| Active | Check | Inactive sources are skipped by the producer |
| Host | Data | Not required for SQLite |
| Port | Int | Defaults: MySQL=3306, PG=5432, MSSQL=1433 |
| Database Name / File Path | Data | For SQLite: absolute path e.g. `/home/user/erp.db` |
| Username | Data | Not required for SQLite |
| Password | Password | Stored encrypted by Frappe |
| Notes | Small Text | Free text |

### Test Connection Button

The form has a **Test Connection** button (whitelisted method). Click it after saving to verify credentials before setting up mappings.

```python
# db_source_config.py — what happens when you click "Test Connection"
@frappe.whitelist()
def test_connection(self):
    conn = _open_connection(self)   # opens real DB connection
    conn.close()
    frappe.msgprint("Connection successful!", indicator="green", alert=True)
```

### Connection Logic (Under the Hood)

```python
def _open_connection(doc):
    if doc.db_type == "SQLite":
        import sqlite3
        return sqlite3.connect(doc.database_name)

    if doc.db_type == "MySQL":
        import pymysql
        return pymysql.connect(host=doc.host, port=int(doc.port or 3306),
            database=doc.database_name, user=doc.username,
            password=doc.get_password("password"),
            cursorclass=pymysql.cursors.DictCursor)

    if doc.db_type == "PostgreSQL":
        import psycopg2
        return psycopg2.connect(host=doc.host, port=int(doc.port or 5432),
            dbname=doc.database_name, user=doc.username,
            password=doc.get_password("password"))

    if doc.db_type == "MSSQL":
        import pyodbc
        return pyodbc.connect(
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={doc.host},{doc.port or 1433};"
            f"DATABASE={doc.database_name};"
            f"UID={doc.username};PWD={doc.get_password('password')}")
```

### Example Record

```
Connection Name : Local SQLite
Database Type   : SQLite
Active          : ✓
Database Name   : /home/npk/frappe-bench/local_erp.db
```

### Related Documents Panel

Once you save a DB Source Config, the form shows a **Table Mappings** panel at the bottom — all DB Table Mapping records that reference this connection. Click one to open it directly.

---

## 4. Step 2 — DB Table Mapping

**Where**: ERPNext → ERP Kafka Bridge → DB Table Mapping

**Purpose**: Define which table in the source DB maps to which Kafka topic and which ERPNext DocType. One record per table you want to sync.

### Fields

| Field | Type | Notes |
|-------|------|-------|
| Mapping Name | Data (autoname) | Unique label, e.g. `Items - Local SQLite` |
| DB Source | Link → DB Source Config | Which connection to use |
| Enabled | Check | Disabled mappings are skipped |
| **Source Section** | | |
| Source Table | Data | Exact table name in the source DB |
| Primary Key Column | Data | Used as Kafka message key; also used to mark published |
| WHERE Clause | Small Text | Optional SQL filter — without the `WHERE` keyword |
| Published Flag Column | Data | If set, this column is set to `1` after publishing (prevents re-sending) |
| **Target Section** | | |
| Kafka Topic | Data | Messages are produced to this topic |
| Target DocType | Link → DocType | ERPNext doctype to create/update |
| ERPNext Name Field | Data | Which mapped field becomes the ERPNext document `name` |
| **Field Mappings** | Table | Child rows — see Step 3 |

### How the Producer Uses This

```
DB Table Mapping: "Items - Local SQLite"
  db_source            = "Local SQLite"
  source_table         = "items"
  primary_key_column   = "item_code"
  where_clause         = ""               (all rows)
  published_flag_column= "is_published"   (set to 1 after send)
  kafka_topic          = "erp.masters.item"
  target_doctype       = "Item"
  name_target_field    = "item_code"
```

The producer runs this SQL:
```sql
SELECT * FROM items
WHERE is_published = 0 OR is_published IS NULL
```

Then publishes each row as:
```json
{
  "item_code":     "ITEM-0012",
  "item_name":     "Armoured Cable 4x16mm",
  "item_group":    "Products",
  "uom":           "Mtr",
  "standard_rate": 420.0,
  "description":   "4 core 16mm armoured cable"
}
```

Key insight: **the payload uses source column names and raw source values** — no transformation happens in the producer. All transformation logic lives in the consumer, powered by the DB Field Mapping rows.

### How the Consumer Uses This

When a message arrives on `erp.masters.item`, the consumer calls `get_mapping_for_topic("erp.masters.item")` which returns this same DB Table Mapping doc. It then uses `field_mappings` to transform the payload into an ERPNext Item dict.

---

## 5. Step 3 — DB Field Mapping

**Where**: Inside the DB Table Mapping form — the **Field Mappings** table at the bottom.

**Purpose**: One row per column. Maps source column → ERPNext target field. Applies optional data transformations.

### Fields

| Field | Type | Notes |
|-------|------|-------|
| Source Column | Data | Column name in the source DB table |
| Target Field | Data | ERPNext field name in the target DocType |
| Transform Type | Select | Direct / Constant / Value Map |
| Constant Value | Data | Shown only when Transform Type = Constant |
| Value Map (JSON) | Code | Shown only when Transform Type = Value Map |

### Transform Types

**Direct** — copy the value as-is:
```
source_column: item_code   →   target_field: item_code
source_column: item_name   →   target_field: item_name
```

**Constant** — ignore source value, always inject a fixed value:
```
source_column: (any)       →   target_field: is_stock_item
constant_value: 1
```
Useful for setting required ERPNext fields that don't exist in the source DB.

**Value Map** — translate source values to ERPNext-valid values using a JSON dict:
```
source_column: uom         →   target_field: stock_uom
value_map_json: {
  "Mtr": "Meter",
  "mtr": "Meter",
  "Ltr": "Litre",
  "Kg":  "Kg",
  "Nos": "Nos",
  "Pcs": "Nos"
}
```
If the source value isn't in the map, the raw value is passed through unchanged.

### Full Example — Items Mapping

| Source Column | Target Field | Transform | Config |
|---------------|-------------|-----------|--------|
| item_code | item_code | Direct | |
| item_code | name | Direct | (sets ERPNext doc name) |
| item_name | item_name | Direct | |
| item_group | item_group | Direct | |
| uom | stock_uom | Value Map | `{"Mtr":"Meter","Ltr":"Litre","Kg":"Kg","Nos":"Nos","Pcs":"Nos"}` |
| standard_rate | standard_rate | Direct | |
| description | description | Direct | |

### What the Consumer Does with This

```python
def _dynamic_transform(record, mapping):
    doc = {"doctype": mapping.target_doctype}   # e.g. "Item"

    for fm in mapping.field_mappings:
        src   = fm.source_column     # e.g. "uom"
        tgt   = fm.target_field      # e.g. "stock_uom"
        ttype = fm.transform_type    # e.g. "Value Map"

        if ttype == "Constant":
            doc[tgt] = fm.constant_value

        elif ttype == "Value Map":
            raw = record.get(src)    # "Mtr"
            vmap = json.loads(fm.value_map_json or "{}")
            doc[tgt] = vmap.get(str(raw), raw)   # → "Meter"

        else:  # Direct
            doc[tgt] = record.get(src)

    # Set the ERPNext document name
    if mapping.name_target_field and doc.get(mapping.name_target_field):
        doc["name"] = doc[mapping.name_target_field]   # "ITEM-0012"

    return doc
```

Result for ITEM-0012:
```python
{
    "doctype":       "Item",
    "name":          "ITEM-0012",
    "item_code":     "ITEM-0012",
    "item_name":     "Armoured Cable 4x16mm",
    "item_group":    "Products",
    "stock_uom":     "Meter",       # ← Value Map applied: "Mtr" → "Meter"
    "standard_rate": 420.0,
    "description":   "4 core 16mm armoured cable",
}
```

---

## 6. Step 4 — Kafka Bridge Config

**Where**: ERPNext → ERP Kafka Bridge → Kafka Bridge Config (Single DocType — one global record)

**Purpose**: Kafka connection settings + company-level ERPNext defaults used by all transformers.

### Fields

| Field | Notes |
|-------|-------|
| Bootstrap Servers | Kafka broker address, e.g. `localhost:9092` |
| Consumer Group ID | Kafka consumer group, e.g. `erpnext-consumer` |
| Is Active | Master switch for the consumer |
| Company | ERPNext company name used in invoices/accounts |
| Selling Price List | Default price list |
| Income Account | e.g. `Sales - KJ` |
| Cost Center | e.g. `Main - KJ` |
| Debit To | Accounts receivable account |
| Kafka Topic Config | Child table — list of topics the consumer subscribes to |

### Set Up via Bench (First Time)

```bash
bench --site kalyan.com execute erp_kafka_bridge.setup_config.set_defaults
```

Output:
```
bootstrap_servers: localhost:9092
consumer_group_id: erpnext-consumer
is_active: 1
company: Kalyan Jewellers
selling_price_list: Standard Selling
income_account: Sales - KJ
cost_center: Main - KJ
debit_to: Debtors - KJ
```

---

## 7. Step 5 — Dynamic Producer

**File**: `erp_kafka_bridge/kafka/dynamic_producer.py`

**Purpose**: Read all active DB Table Mappings, connect to source databases, fetch unpublished rows, publish each row as a Kafka JSON message.

### How It Works — Step by Step

```
run(db_source=None, mapping_name=None)
    │
    ├─ get_active_mappings()
    │    └─ frappe.get_all("DB Table Mapping", filters={"is_enabled": 1})
    │       returns list of mapping docs with their field_mappings child rows
    │
    ├─ For each mapping:
    │    ├─ _get_producer()   → confluent_kafka.Producer(bootstrap_servers)
    │    │
    │    ├─ fetch_rows(config_name, source_table, where_clause, published_flag_column)
    │    │    ├─ _open_connection(DB Source Config)   → DB cursor
    │    │    └─ SELECT * FROM {table} WHERE {published_flag_column} = 0 ...
    │    │
    │    └─ For each row:
    │         ├─ _build_raw_payload(row, field_mappings)
    │         │    └─ {fm.source_column: row.get(fm.source_column) for fm in mappings}
    │         │       e.g. {"item_code": "ITEM-0012", "uom": "Mtr", ...}
    │         │
    │         ├─ producer.produce(topic, key=pk_value, value=json.dumps(payload))
    │         │
    │         └─ mark_published(conn, table, flag_column, pk_column, pk_value)
    │              UPDATE items SET is_published = 1 WHERE item_code = 'ITEM-0012'
    │
    └─ producer.flush()   ← wait for all messages to be acknowledged
```

### Running the Producer

**All active mappings:**
```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run
```

**Only one DB source:**
```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run \
  --kwargs '{"db_source": "Local SQLite"}'
```

**Only one specific mapping:**
```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run \
  --kwargs '{"mapping_name": "Items - Local SQLite"}'
```

### Sample Output

```
[Items - Local SQLite] Local SQLite → items → erp.masters.item
  SENT key=ITEM-0011
  SENT key=ITEM-0012
  SENT key=ITEM-0013
  Sent 3 rows from items

[Dynamic Producer] Done. Total sent: 3 | Errors: 0
```

### Producer Source Code

```python
def _build_raw_payload(row, field_mappings):
    """Send raw source column values — consumer applies transforms using DB Field Mapping config."""
    return {fm.source_column: row.get(fm.source_column) for fm in field_mappings}


def run(db_source=None, mapping_name=None):
    mappings = get_active_mappings(db_source=db_source)
    if mapping_name:
        mappings = [m for m in mappings if m.name == mapping_name]

    producer = _get_producer()

    for mapping in mappings:
        conn, rows = fetch_rows(
            config_name=mapping.db_source,
            source_table=mapping.source_table,
            where_clause=mapping.where_clause or None,
            published_flag_column=mapping.published_flag_column or None,
        )
        for row in rows:
            payload = _build_raw_payload(row, mapping.field_mappings)
            pk_value = row.get(mapping.primary_key_column)

            producer.produce(
                mapping.kafka_topic,
                key=str(pk_value).encode() if pk_value else None,
                value=json.dumps(payload).encode(),
            )
            producer.poll(0)

            if mapping.published_flag_column and pk_value:
                mark_published(conn, db_type, mapping.source_table,
                    mapping.published_flag_column, mapping.primary_key_column, pk_value)

        producer.flush()
        conn.close()
```

---

## 8. Step 6 — Dynamic Consumer

**File**: `erp_kafka_bridge/kafka/consumer.py`

**Purpose**: Subscribe to Kafka topics, resolve which DB Table Mapping handles each topic, apply field-level transforms, create or update ERPNext documents, log the result.

### How It Works — Step by Step

```
run_consumer_batch(topic_override, idle_timeout)
    │
    ├─ _load_config()   → Kafka Bridge Config (bootstrap, group_id, company ctx)
    ├─ consumer.subscribe(topics)
    │
    └─ Poll loop (exits after idle_timeout seconds of no messages):
         │
         ├─ consumer.poll(1.0)   → Kafka message
         │
         ├─ _resolve_transformer(topic)
         │    ├─ get_mapping_for_topic(topic)  → DB Table Mapping doc (if exists)
         │    └─ fallback: TRANSFORMER_MAP[topic]  (static Python function)
         │
         ├─ json.loads(msg.value())  → record dict
         │
         ├─ _dynamic_transform(record, mapping)
         │    └─ applies Direct / Constant / Value Map per field_mappings rows
         │       returns: {"doctype": "Item", "name": "ITEM-0012", ...}
         │
         ├─ frappe.db.exists(doctype, name)
         │    ├─ EXISTS  → frappe.get_doc + doc.update() + doc.save()
         │    └─ NEW     → frappe.get_doc(doc_dict) + doc.insert()
         │
         ├─ frappe.db.commit()
         ├─ _log_sync(topic, status="Success", ...)  → Kafka Sync Log
         └─ consumer.commit(message=msg)   → mark offset as consumed
```

### Resolver — Dynamic vs Static

```python
# If a DB Table Mapping exists for this topic → use it (dynamic)
# Otherwise fall back to static Python transformer functions
TRANSFORMER_MAP = {
    "erp.masters.customer": transform_customer,
    "erp.masters.item":     transform_item,
    "erp.sales_invoices":   transform_invoice,
}

def _resolve_transformer(topic):
    mapping = get_mapping_for_topic(topic)   # check DB Table Mapping
    if mapping:
        return None, mapping                 # use dynamic path
    return TRANSFORMER_MAP.get(topic), None  # use static path
```

This means: existing static transformer code still works unchanged. Dynamic configuration is layered on top — it takes priority when a DB Table Mapping exists for the topic.

### Running the Consumer (Batch Mode — for testing)

```bash
# Single topic, exits after 6 seconds of silence
bench --site kalyan.com execute erp_kafka_bridge.kafka.consumer.run_consumer_batch \
  --kwargs '{"topic_override": ["erp.masters.item"], "idle_timeout": 6}'
```

Sample output:
```
[Kafka Batch] Company: Kalyan Jewellers | Topics: ['erp.masters.item']
[OK] erp.masters.item | Item | ITEM-0011
[OK] erp.masters.item | Item | ITEM-0012
[OK] erp.masters.item | Item | ITEM-0013

[Kafka Batch] Done. Processed 3 messages.
```

### Running the Consumer (Continuous — for production)

```bash
# Continuous, subscribes to all enabled topics from Kafka Bridge Config
bench --site kalyan.com execute erp_kafka_bridge.kafka.consumer.run_consumer
```

Or as a background worker (if bench command hook is registered):
```bash
bench --site kalyan.com kafka-worker
```

### Dead Letter Queue

When a message fails (transform error, validation error, etc.):
1. The error is logged to **Kafka Sync Log** (status = Failed)
2. The message is re-published to topic `erp.dlq` with the original payload + error text
3. The offset is committed — the failed message won't block future messages
4. Check failures: `bench --site kalyan.com execute erp_kafka_bridge.setup_config.check_errors`

---

## 9. End-to-End Demo: Items

This is the exact flow we ran to sync items from a local SQLite database into ERPNext Item Master.

### Prerequisites

```
✓ ERPNext running at http://localhost:8002
✓ Kafka broker at localhost:9092 (or Docker)
✓ erp_kafka_bridge app installed on site kalyan.com
✓ Kafka Bridge Config saved with bootstrap_servers and company fields
```

### Step A — Prepare the Source Database

```python
# Create items table in SQLite
import sqlite3
conn = sqlite3.connect("/home/npk/frappe-bench/local_erp.db")
conn.execute("""
    CREATE TABLE IF NOT EXISTS items (
        item_code TEXT PRIMARY KEY,
        item_name TEXT,
        item_group TEXT DEFAULT 'Products',
        uom TEXT DEFAULT 'Nos',
        standard_rate REAL DEFAULT 0,
        description TEXT,
        is_published INTEGER DEFAULT 0
    )
""")
# Insert sample items
conn.execute("INSERT OR REPLACE INTO items VALUES ('ITEM-0011','Three Phase Energy Meter','Products','Nos',2800,'3-phase energy meter',0)")
conn.execute("INSERT OR REPLACE INTO items VALUES ('ITEM-0012','Armoured Cable 4x16mm','Products','Mtr',420,'4 core 16mm armoured cable',0)")
conn.execute("INSERT OR REPLACE INTO items VALUES ('ITEM-0013','AMC Charges Annual','Services','Nos',5000,'Annual maintenance contract',0)")
conn.commit()
```

### Step B — Create DB Source Config in ERPNext UI

```
ERPNext → ERP Kafka Bridge → DB Source Config → New

  Connection Name : Local SQLite
  Database Type   : SQLite
  Active          : ✓
  Database Name   : /home/npk/frappe-bench/local_erp.db

  [Save] → [Test Connection] → "Connection successful!" ✓
```

Or via bench (seeds the record programmatically):
```bash
bench --site kalyan.com execute erp_kafka_bridge.setup_config.seed_db_source_config
```

### Step C — Create DB Table Mapping in ERPNext UI

```
ERPNext → ERP Kafka Bridge → DB Table Mapping → New

  Mapping Name         : Items - Local SQLite
  DB Source            : Local SQLite
  Enabled              : ✓
  Source Table         : items
  Primary Key Column   : item_code
  Published Flag Column: is_published
  Kafka Topic          : erp.masters.item
  Target DocType       : Item
  ERPNext Name Field   : item_code

  Field Mappings (child table):
  ┌─────────────────┬────────────────┬────────────┬──────────────────────────────────┐
  │ Source Column   │ Target Field   │ Transform  │ Config                           │
  ├─────────────────┼────────────────┼────────────┼──────────────────────────────────┤
  │ item_code       │ item_code      │ Direct     │                                  │
  │ item_code       │ name           │ Direct     │                                  │
  │ item_name       │ item_name      │ Direct     │                                  │
  │ item_group      │ item_group     │ Direct     │                                  │
  │ uom             │ stock_uom      │ Value Map  │ {"Mtr":"Meter","Nos":"Nos",...}   │
  │ standard_rate   │ standard_rate  │ Direct     │                                  │
  │ description     │ description    │ Direct     │                                  │
  └─────────────────┴────────────────┴────────────┴──────────────────────────────────┘

  [Save]
```

### Step D — Run the Producer

```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run \
  --kwargs '{"mapping_name": "Items - Local SQLite"}'
```

Expected output:
```
[Items - Local SQLite] Local SQLite → items → erp.masters.item
  SENT key=ITEM-0011
  SENT key=ITEM-0012
  SENT key=ITEM-0013
  Sent 3 rows from items

[Dynamic Producer] Done. Total sent: 3 | Errors: 0
```

What happened:
- Fetched 3 unpublished rows from SQLite (is_published = 0)
- Published 3 JSON messages to Kafka topic `erp.masters.item`
- Marked all 3 rows as is_published = 1 in SQLite

### Step E — Run the Consumer

```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.consumer.run_consumer_batch \
  --kwargs '{"topic_override": ["erp.masters.item"], "idle_timeout": 6}'
```

Expected output:
```
[Kafka Batch] Company: Kalyan Jewellers | Topics: ['erp.masters.item']
[OK] erp.masters.item | Item | ITEM-0011
[OK] erp.masters.item | Item | ITEM-0012
[OK] erp.masters.item | Item | ITEM-0013

[Kafka Batch] Done. Processed 3 messages.
```

### Step F — Verify in ERPNext

```bash
bench --site kalyan.com execute frappe.client.get_list \
  --kwargs '{"doctype":"Item","filters":[["item_code","like","ITEM-00%"]],"fields":["item_code","item_name","stock_uom","item_group","standard_rate"]}'
```

Result:
```
ITEM-0011 | Three Phase Energy Meter  | Nos   | Products | 2800.0
ITEM-0012 | Armoured Cable 4x16mm     | Meter | Products |  420.0   ← Value Map: Mtr → Meter
ITEM-0013 | AMC Charges Annual        | Nos   | Services | 5000.0
```

Or in the UI: **ERPNext → Stock → Item** → filter by item_code.

---

## 10. Adding a New Mapping

### Example: Sync Customers from MySQL ERP

**Step 1** — Create DB Source Config:
```
Connection Name : Prod MySQL ERP
Database Type   : MySQL
Host            : 192.168.1.50
Port            : 3306
Database Name   : erp_prod
Username        : readonly_user
Password        : ****
```

**Step 2** — Create DB Table Mapping:
```
Mapping Name         : Customers - Prod MySQL
DB Source            : Prod MySQL ERP
Source Table         : customer_master
Primary Key Column   : cust_code
Published Flag Column: kafka_sent
Kafka Topic          : erp.masters.customer
Target DocType       : Customer
ERPNext Name Field   : customer_name

Field Mappings:
  cust_code   → name           (Direct)
  cust_name   → customer_name  (Direct)
  cust_type   → customer_type  (Value Map: {"RETAIL":"Individual","CORP":"Company"})
  territory   → territory      (Direct)
  cust_group  → customer_group (Constant → "All Customer Groups")
```

**Step 3** — Run producer for only this mapping:
```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run \
  --kwargs '{"mapping_name": "Customers - Prod MySQL"}'
```

**Step 4** — Consume:
```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.consumer.run_consumer_batch \
  --kwargs '{"topic_override": ["erp.masters.customer"], "idle_timeout": 6}'
```

No code changes required — only ERPNext UI configuration.

---

## 11. Transform Types Reference

### Direct
```
Source DB      Kafka Payload      ERPNext Doc
item_code  ──► item_code ──────► item_code
```
Value is passed through unchanged.

### Constant
```
Source DB      Kafka Payload        ERPNext Doc
(any col)  ──► (ignored) ─────────► is_stock_item = 1
```
Injects a fixed value regardless of what's in the source. Use for required ERPNext fields that don't exist in the source database.

### Value Map
```
Source DB      Kafka Payload      Translation Dict     ERPNext Doc
uom = "Mtr" ─► uom = "Mtr" ────► {"Mtr": "Meter"} ──► stock_uom = "Meter"
uom = "Nos" ─► uom = "Nos" ────► {"Nos": "Nos"}   ──► stock_uom = "Nos"
uom = "XYZ" ─► uom = "XYZ" ────► (not found)      ──► stock_uom = "XYZ"  ← passthrough
```
Value Map JSON is entered in the child table's **Value Map (JSON)** field. Must be valid JSON. If the source value is not in the map, it is passed through as-is.

---

## 12. Troubleshooting & Logs

### Check Sync Logs

```bash
bench --site kalyan.com execute erp_kafka_bridge.setup_config.check_errors
```

Or in ERPNext UI: **ERP Kafka Bridge → Kafka Sync Log**

Each log entry shows:
- `topic` — which Kafka topic
- `entity_type` — which ERPNext DocType
- `entity_id` — which document name
- `status` — Success / Failed
- `error_message` — full Python traceback on failure
- `raw_payload` — the original Kafka message (first 2000 chars)
- `processed_at` — timestamp

### Common Issues

| Symptom | Cause | Fix |
|---------|-------|-----|
| `No active mappings found` | DB Table Mapping `is_enabled = 0` | Enable the mapping in ERPNext |
| `Connection failed: unable to open database` | Wrong file path in DB Source Config | Check `database_name` field |
| Wrong UOM in ERPNext | Value Map JSON wrong or source value missing | Update value_map_json in DB Field Mapping |
| Item created but `name` is auto-generated | `name_target_field` not set or field not mapped | Set `name_target_field = item_code` in DB Table Mapping |
| Messages re-sent on every run | `published_flag_column` not set | Set it to a column like `is_published` (INT) in source table |
| Consumer exits immediately | No messages in topic | Run producer first; or increase `idle_timeout` |
| `No transformer for topic` | Topic not in DB Table Mapping AND not in TRANSFORMER_MAP | Create a DB Table Mapping for the topic |

### Check Kafka Messages Directly (without consuming)

```bash
# List topics
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Read messages from beginning (does not commit offset)
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic erp.masters.item \
  --from-beginning \
  --max-messages 5
```

---

## 13. File & Folder Reference

```
erp_kafka_bridge/
├── erp_kafka_bridge/
│   ├── hooks.py                         ← commands registration (bench kafka-worker)
│   ├── setup_config.py                  ← seed/check helpers (bench execute)
│   └── doctype/
│       ├── kafka_bridge_config/         ← Global Kafka + company settings (Single)
│       ├── kafka_topic_config/          ← Child table: topic list for consumer
│       ├── kafka_sync_log/              ← Audit log: every message processed
│       ├── db_source_config/
│       │   ├── db_source_config.json    ← Doctype schema: fields, links panel
│       │   └── db_source_config.py      ← _open_connection, fetch_rows, mark_published
│       ├── db_table_mapping/
│       │   ├── db_table_mapping.json    ← Doctype schema: table→topic→doctype
│       │   └── db_table_mapping.py      ← get_active_mappings, get_mapping_for_topic
│       └── db_field_mapping/
│           ├── db_field_mapping.json    ← Child doctype schema (istable:1)
│           └── db_field_mapping.py      ← DBFieldMapping class (pass-through)
└── kafka/
    ├── dynamic_producer.py              ← run(), _build_raw_payload()
    ├── consumer.py                      ← run_consumer, run_consumer_batch,
    │                                       _dynamic_transform, _resolve_transformer
    └── transformers/
        ├── customer.py                  ← Static transformer (backwards compat)
        ├── item.py                      ← Static transformer (backwards compat)
        └── sales_invoice.py             ← Static transformer (backwards compat)
```

### Key Bench Commands

```bash
# Seed initial config (first-time setup)
bench --site kalyan.com execute erp_kafka_bridge.setup_config.set_defaults
bench --site kalyan.com execute erp_kafka_bridge.setup_config.seed_db_source_config

# Run producer (publish DB rows to Kafka)
bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run
bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run \
  --kwargs '{"mapping_name": "Items - Local SQLite"}'

# Run consumer (batch — for testing/one-shot)
bench --site kalyan.com execute erp_kafka_bridge.kafka.consumer.run_consumer_batch \
  --kwargs '{"topic_override": ["erp.masters.item"], "idle_timeout": 6}'

# Run consumer (continuous — for production)
bench --site kalyan.com execute erp_kafka_bridge.kafka.consumer.run_consumer

# Check failures
bench --site kalyan.com execute erp_kafka_bridge.setup_config.check_errors
```

---

## Summary: The Mental Model

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  CONFIGURATION (in ERPNext UI — no code changes needed)                     │
│                                                                              │
│  DB Source Config                                                            │
│  "WHERE is the source data?"                                                 │
│  → database type, host, credentials, file path                              │
│                                                                              │
│  DB Table Mapping                                                            │
│  "WHICH table → WHICH topic → WHICH doctype?"                               │
│  → source table, PK column, kafka topic, target doctype, filter             │
│                                                                              │
│  DB Field Mapping (child rows)                                               │
│  "HOW does each column map and transform?"                                   │
│  → source column, target field, Direct / Constant / Value Map               │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│  RUNTIME (bench execute commands)                                            │
│                                                                              │
│  Dynamic Producer  reads config → queries DB → publishes raw rows to Kafka  │
│                                                                              │
│  Dynamic Consumer  reads Kafka → applies config → creates/updates ERPNext   │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Design principle**: The producer sends raw data (no transformation). The consumer applies all transformation logic. The DB Field Mapping config is the single source of truth. Change it in the ERPNext UI and re-run the consumer — no code deploys needed.
