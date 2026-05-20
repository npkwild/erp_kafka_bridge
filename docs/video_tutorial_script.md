# ERP Kafka Bridge — Video Tutorial Script
### "Sync Any Database into ERPNext via Kafka, Without Writing Code"
**Target Duration:** 7–8 minutes | **Audience:** Frappe developers, ERPNext consultants

---

## SECTION 1 — Intro
**[DURATION: 30s total]**

---

**Beat 1.1**
- **[SCREEN]** Title card: "ERP Kafka Bridge — Sync Any Database into ERPNext via Apache Kafka"
- **[NARRATION]** If you've ever had to pull data from a legacy system — a MySQL ERP, a PostgreSQL warehouse, or even a SQLite file — into ERPNext, you know the usual answer is a one-off Python script per table.
- **[HIGHLIGHT]** Fade in icons: MySQL → Python script → ERPNext. Then cross it out.
- **[DURATION]** 10s

**Beat 1.2**
- **[SCREEN]** Stack diagram appears: "External DB → Kafka → ERPNext"
- **[NARRATION]** This project replaces that with a single generic pipeline built on Apache Kafka, where the entire mapping configuration lives inside ERPNext itself — no new code per table, ever.
- **[HIGHLIGHT]** Arrow from "ERPNext UI Config" pointing down to both Producer and Consumer
- **[DURATION]** 12s

**Beat 1.3**
- **[SCREEN]** Quick cuts: ERPNext UI → terminal output → ERPNext Item Master with ITEM-0012 open
- **[NARRATION]** By the end of this tutorial you'll have seen it go end-to-end: rows from a SQLite file, through Kafka, landing in ERPNext Item Master — unit of measure translated automatically.
- **[HIGHLIGHT]** Zoom on `stock_uom = Meter`
- **[DURATION]** 8s

---

## SECTION 2 — Architecture Overview
**[DURATION: 60s total]**

---

**Beat 2.1**
- **[SCREEN]** Display ASCII architecture diagram from the guide (rendered cleanly in a dark terminal or draw.io-style box):
```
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
                                                         ▼
                                          ┌──────────────────────────────────┐
                                          │          Apache Kafka            │
                                          │  Topic: erp.masters.item         │
                                          └──────────────┬───────────────────┘
                                                         │ consumer.poll()
                                                         ▼
                                          ┌──────────────────────────────────┐
                                          │  Dynamic Consumer (consumer.py)  │
                                          │  _dynamic_transform(record)      │
                                          │  frappe.get_doc / insert / save  │
                                          └──────────────┬───────────────────┘
                                                         ▼
                                          ┌──────────────────────────────────┐
                                          │         ERPNext                  │
                                          │  Item Master / Customer / ...    │
                                          └──────────────────────────────────┘
```
- **[NARRATION]** Three moving parts. The **Producer** reads your source database, picks up rows that haven't been sent yet, and publishes each one as a JSON message to a Kafka topic.
- **[HIGHLIGHT]** Animate arrow: Source DB → Producer → Kafka
- **[DURATION]** 15s

**Beat 2.2**
- **[SCREEN]** Same diagram, highlight the Kafka box and the Consumer box
- **[NARRATION]** Kafka sits in the middle as the durable buffer — messages wait there until a consumer picks them up. The **Consumer** reads those messages, applies your field-level transform rules, then calls `frappe.get_doc` to insert or update the ERPNext document.
- **[HIGHLIGHT]** Zoom on "consumer.poll()" → "_dynamic_transform" → "frappe.get_doc"
- **[DURATION]** 15s

**Beat 2.3**
- **[SCREEN]** Highlight the bottom ERPNext UI Configuration panel from the diagram:
```
 ┌──────────────────────────────── ERPNext UI (Configuration) ──────────────┐
 │  Kafka Bridge Config ──► bootstrap_servers, group_id, company defaults   │
 │  DB Source Config    ──► Connection details per source database           │
 │  DB Table Mapping    ──► table → topic → doctype, PK column, filter      │
 │  DB Field Mapping    ──► source_column → target_field + transform        │
 │  Kafka Sync Log      ──► Audit trail: Success / Failed per message       │
 └───────────────────────────────────────────────────────────────────────────┘
```
- **[NARRATION]** The key design decision: **all mapping logic is configuration, not code**. Five doctypes in ERPNext control everything — connection credentials, table-to-topic routing, and column-level transformations. The Python scripts never change when you add a new table.
- **[HIGHLIGHT]** Draw a bracket around all five config doctypes, label it "Zero-code config layer"
- **[DURATION]** 18s

**Beat 2.4**
- **[SCREEN]** Two-column split: left = "Producer sends RAW source values", right = "Consumer applies transforms"
- **[NARRATION]** One important detail: the producer deliberately sends raw data with no transformation. The consumer is the single place where transforms are applied, using your DB Field Mapping config. This means you can re-process a topic with updated rules without touching the producer at all.
- **[HIGHLIGHT]** Arrow label: "Single source of truth = DB Field Mapping config"
- **[DURATION]** 12s

---

## SECTION 3 — ERPNext Configuration — No Code Setup
**[DURATION: 120s total]**

---

### 3a — Kafka Bridge Config

**Beat 3.1**
- **[SCREEN]** ERPNext UI → navigate to ERP Kafka Bridge → Kafka Bridge Config (Single DocType form open)
- **[NARRATION]** Start with the global settings. Kafka Bridge Config is a Single DocType — one record for the whole site. Set your Kafka broker address and consumer group ID here.
- **[HIGHLIGHT]** `bootstrap_servers = localhost:9092`, `consumer_group_id = erpnext-consumer`
- **[DURATION]** 12s

**Beat 3.2**
- **[SCREEN]** Same form, scroll down to Company fields: Company, Selling Price List, Income Account, Cost Center, Debit To
- **[NARRATION]** These company-level defaults are injected into every transformed document — useful when your target doctypes like Sales Invoice require an account or cost center that isn't in the source data.
- **[HIGHLIGHT]** Circle the Company field and the financial account fields
- **[DURATION]** 10s

---

### 3b — DB Source Config

**Beat 3.3**
- **[SCREEN]** ERPNext → ERP Kafka Bridge → DB Source Config → New form
- **[NARRATION]** Next, the DB Source Config. One record per external database. For our demo this is a SQLite file on the local filesystem.
- **[HIGHLIGHT]** Fields: `Connection Name = Local SQLite`, `Database Type = SQLite`, `Active = checked`, `Database Name = /home/npk/frappe-bench/local_erp.db`
- **[DURATION]** 10s

**Beat 3.4**
- **[SCREEN]** Cursor hovers over "Test Connection" button, then click — green alert appears: "Connection successful!"
- **[NARRATION]** After saving, hit Test Connection. This calls `_open_connection()` under the hood — the same function the producer will use at runtime — so if this passes, you know your credentials are good before writing a single mapping.
- **[HIGHLIGHT]** Green alert message: `Connection successful!`
- **[DURATION]** 10s

---

### 3c — DB Table Mapping

**Beat 3.5**
- **[SCREEN]** ERPNext → DB Table Mapping → New form. Fill in top fields one by one.
- **[NARRATION]** DB Table Mapping is where you wire up the route: which source table, which Kafka topic, which ERPNext doctype. Set the Mapping Name to something descriptive like "Items - Local SQLite".
- **[HIGHLIGHT]** Fields: `Mapping Name`, `DB Source = Local SQLite`, `Enabled = checked`
- **[DURATION]** 10s

**Beat 3.6**
- **[SCREEN]** Source section fields visible
- **[NARRATION]** In the Source section: `Source Table = items`, `Primary Key Column = item_code` — this becomes the Kafka message key. `Published Flag Column = is_published` — once a row is sent, the producer sets this to 1 so it's never re-sent on the next run.
- **[HIGHLIGHT]** Circle `published_flag_column = is_published` with annotation: "prevents duplicate sends"
- **[DURATION]** 12s

**Beat 3.7**
- **[SCREEN]** Target section fields
- **[NARRATION]** In the Target section: `Kafka Topic = erp.masters.item`, `Target DocType = Item`, and `ERPNext Name Field = item_code` — this is the field the consumer will use to set the ERPNext document name.
- **[HIGHLIGHT]** `name_target_field = item_code` → arrow → `doc["name"] = "ITEM-0012"`
- **[DURATION]** 10s

---

### 3d — DB Field Mapping

**Beat 3.8**
- **[SCREEN]** Scroll down to Field Mappings child table. First row being added: `item_code → item_code → Direct`
- **[NARRATION]** Now the child table — one row per column. Transform type "Direct" is a straight copy: source value lands in target field unchanged.
- **[HIGHLIGHT]** Row 1: `Source Column = item_code | Target Field = item_code | Transform Type = Direct`
- **[DURATION]** 8s

**Beat 3.9**
- **[SCREEN]** Adding row with Transform Type = "Constant", showing `is_stock_item → 1`
- **[NARRATION]** Transform type "Constant" ignores the source value entirely and always injects a fixed value. Useful for required ERPNext fields that simply don't exist in the source database.
- **[HIGHLIGHT]** `Constant Value = 1` field appears as row is being filled
- **[DURATION]** 8s

**Beat 3.10**
- **[SCREEN]** Adding the key row: `uom → stock_uom → Value Map`. Click into the Value Map JSON field — JSON editor opens:
```json
{
  "Mtr": "Meter",
  "mtr": "Meter",
  "Ltr": "Litre",
  "Kg":  "Kg",
  "Nos": "Nos",
  "Pcs": "Nos"
}
```
- **[NARRATION]** Transform type "Value Map" is the most powerful. Paste a JSON dictionary — the consumer looks up the raw source value as a key and substitutes the mapped value. So when the source has `uom = "Mtr"`, ERPNext gets `stock_uom = "Meter"`. If the value isn't in the map, it passes through unchanged.
- **[HIGHLIGHT]** Arrow: `"Mtr"` → dictionary lookup → `"Meter"`. Annotation: "passthrough if key not found"
- **[DURATION]** 14s

**Beat 3.11**
- **[SCREEN]** Completed Field Mappings table with all 7 rows visible:

| Source Column | Target Field | Transform | Config |
|---|---|---|---|
| item_code | item_code | Direct | |
| item_code | name | Direct | |
| item_name | item_name | Direct | |
| item_group | item_group | Direct | |
| uom | stock_uom | Value Map | {"Mtr":"Meter",...} |
| standard_rate | standard_rate | Direct | |
| description | description | Direct | |

- **[NARRATION]** Notice that `item_code` appears in two rows — once mapping to `item_code` and once to `name`. That second row, combined with the `ERPNext Name Field` setting, is what makes the document name predictable instead of auto-generated.
- **[HIGHLIGHT]** Draw box around both `item_code` rows
- **[DURATION]** 10s

**Beat 3.12**
- **[SCREEN]** Click Save on the DB Table Mapping form
- **[NARRATION]** Save the mapping. No code was written. The producer and consumer will pick this up automatically on the next run.
- **[HIGHLIGHT]** "Saved" toast notification
- **[DURATION]** 6s

---

## SECTION 4 — The Source Database
**[DURATION: 30s total]**

---

**Beat 4.1**
- **[SCREEN]** Terminal. Run:
```bash
sqlite3 /home/npk/frappe-bench/local_erp.db ".schema items"
```
Output:
```sql
CREATE TABLE items (
    item_code TEXT PRIMARY KEY,
    item_name TEXT,
    item_group TEXT DEFAULT 'Products',
    uom TEXT DEFAULT 'Nos',
    standard_rate REAL DEFAULT 0,
    description TEXT,
    is_published INTEGER DEFAULT 0
);
```
- **[NARRATION]** Here's the source SQLite table. Standard columns plus one important one — `is_published`, the flag the producer uses to track what's been sent.
- **[HIGHLIGHT]** Highlight `is_published INTEGER DEFAULT 0`
- **[DURATION]** 12s

**Beat 4.2**
- **[SCREEN]** Terminal. Run:
```bash
sqlite3 /home/npk/frappe-bench/local_erp.db "SELECT item_code, item_name, uom, standard_rate, is_published FROM items;"
```
Output:
```
ITEM-0011|Three Phase Energy Meter|Nos|2800.0|0
ITEM-0012|Armoured Cable 4x16mm|Mtr|420.0|0
ITEM-0013|AMC Charges Annual|Nos|5000.0|0
```
- **[NARRATION]** Three rows, all with `is_published = 0`. Note ITEM-0012 has `uom = Mtr` — that's the raw legacy abbreviation the Value Map will translate. All three are ready to be published.
- **[HIGHLIGHT]** Circle `Mtr` on ITEM-0012 row. Circle all three `0` values in is_published column.
- **[DURATION]** 18s

---

## SECTION 5 — Running the Producer
**[DURATION: 60s total]**

---

**Beat 5.1**
- **[SCREEN]** Terminal. Type the command slowly:
```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run \
  --kwargs '{"mapping_name": "Items - Local SQLite"}'
```
- **[NARRATION]** Run the producer with `bench execute`. We're passing `mapping_name` to target just this one mapping — you can omit it entirely to run all active mappings at once.
- **[HIGHLIGHT]** Underline `erp_kafka_bridge.kafka.dynamic_producer.run` — this is the `run()` function in `dynamic_producer.py`
- **[DURATION]** 10s

**Beat 5.2**
- **[SCREEN]** Terminal output appears line by line:
```
[Items - Local SQLite] Local SQLite → items → erp.masters.item
  SENT key=ITEM-0011
  SENT key=ITEM-0012
  SENT key=ITEM-0013
  Sent 3 rows from items

[Dynamic Producer] Done. Total sent: 3 | Errors: 0
```
- **[NARRATION]** The first line shows the route: DB source → source table → Kafka topic. Then one `SENT key=` line per row.
- **[HIGHLIGHT]** Bracket the route line. Individual SENT lines.
- **[DURATION]** 10s

**Beat 5.3**
- **[SCREEN]** Split screen: left = `dynamic_producer.py` lines 36–38, right = the JSON payload
```python
# dynamic_producer.py line 36-38
def _build_raw_payload(row, field_mappings):
    """Send raw source column values — consumer applies transforms using DB Field Mapping config."""
    return {fm.source_column: row.get(fm.source_column) for fm in field_mappings}
```
Right side — resulting payload:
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
- **[NARRATION]** The payload is built by `_build_raw_payload` — a one-liner that just copies source column values into a dict. No transformation happens here. Notice `uom = "Mtr"` — still the raw legacy value. The consumer's job is to fix that.
- **[HIGHLIGHT]** Circle `"uom": "Mtr"` in the JSON. Arrow to comment: "consumer applies transforms"
- **[DURATION]** 15s

**Beat 5.4**
- **[SCREEN]** Back to terminal. Re-run the SQLite query:
```bash
sqlite3 /home/npk/frappe-bench/local_erp.db "SELECT item_code, is_published FROM items;"
```
Output:
```
ITEM-0011|1
ITEM-0012|1
ITEM-0013|1
```
- **[NARRATION]** Back in the source DB — all three rows now have `is_published = 1`. This is `mark_published()` at work: after each message is produced, it runs an `UPDATE` on the source table. Run the producer again and these rows will be skipped.
- **[HIGHLIGHT]** All three `1` values, annotation: "won't be re-sent on next run"
- **[DURATION]** 12s

**Beat 5.5**
- **[SCREEN]** Code snippet from `db_source_config.py` lines 96–101:
```python
def mark_published(conn, db_type, source_table, published_flag_column, pk_column, pk_value):
    sql = f"UPDATE {source_table} SET {published_flag_column} = 1 WHERE {pk_column} = ?"
    if db_type in ("MySQL", "PostgreSQL", "MSSQL"):
        sql = sql.replace("?", "%s")
    conn.execute(sql, (pk_value,))
    conn.commit()
```
- **[NARRATION]** `mark_published` handles the SQL dialect difference — SQLite uses `?` as placeholder, MySQL and PostgreSQL use `%s`. Everything else is identical.
- **[HIGHLIGHT]** The `sql.replace("?", "%s")` line with annotation: "dialect-aware"
- **[DURATION]** 13s

---

## SECTION 6 — Messages in Kafka
**[DURATION: 30s total]**

---

**Beat 6.1**
- **[SCREEN]** Terminal. Run kafka-console-consumer from the Docker container:
```bash
docker exec -it kafka-local \
  kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic erp.masters.item \
  --from-beginning \
  --max-messages 3
```
Output (three JSON lines):
```json
{"item_code": "ITEM-0011", "item_name": "Three Phase Energy Meter", "item_group": "Products", "uom": "Nos", "standard_rate": 2800.0, "description": "3-phase energy meter"}
{"item_code": "ITEM-0012", "item_name": "Armoured Cable 4x16mm", "item_group": "Products", "uom": "Mtr", "standard_rate": 420.0, "description": "4 core 16mm armoured cable"}
{"item_code": "ITEM-0013", "item_name": "AMC Charges Annual", "item_group": "Products", "uom": "Nos", "standard_rate": 5000.0, "description": "Annual maintenance contract"}
```
- **[NARRATION]** We can peek at the raw Kafka messages without consuming them — the `--from-beginning` flag re-reads without committing an offset. Three messages, one per item.
- **[HIGHLIGHT]** `--from-beginning` annotation: "read-only peek, won't affect consumer offset"
- **[DURATION]** 15s

**Beat 6.2**
- **[SCREEN]** Zoom into ITEM-0012 line, highlight `"uom": "Mtr"`
- **[NARRATION]** The payload uses raw source column names — `uom`, not `stock_uom`. And the value is still `Mtr`, not `Meter`. This is intentional — the DB Field Mapping config in ERPNext is the single source of truth for all transforms. The consumer applies them.
- **[HIGHLIGHT]** Two-arrow diagram: `uom: "Mtr"` (in Kafka) → Value Map lookup → `stock_uom: "Meter"` (in ERPNext)
- **[DURATION]** 15s

---

## SECTION 7 — Running the Consumer
**[DURATION: 60s total]**

---

**Beat 7.1**
- **[SCREEN]** Terminal. Type the consumer command:
```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.consumer.run_consumer_batch \
  --kwargs '{"topic_override": ["erp.masters.item"], "idle_timeout": 6}'
```
- **[NARRATION]** The consumer has two modes. `run_consumer_batch` is for testing and one-shot runs — it processes all available messages then exits after `idle_timeout` seconds of silence. `run_consumer` is the continuous production mode.
- **[HIGHLIGHT]** `idle_timeout: 6` annotation: "exits 6s after last message — good for bench execute runs"
- **[DURATION]** 12s

**Beat 7.2**
- **[SCREEN]** Consumer output appears:
```
[Kafka Batch] Company: Kalyan Jewellers | Topics: ['erp.masters.item']
[OK] erp.masters.item | Item | ITEM-0011
[OK] erp.masters.item | Item | ITEM-0012
[OK] erp.masters.item | Item | ITEM-0013

[Kafka Batch] Done. Processed 3 messages.
```
- **[NARRATION]** Clean output. `[OK]` means the ERPNext document was inserted or updated successfully, the Kafka offset was committed, and a Kafka Sync Log entry was written. If any message fails, you get `[FAIL]` and the message goes to the dead-letter queue `erp.dlq`.
- **[HIGHLIGHT]** Bracket the three `[OK]` lines. Annotation on format: `[OK] topic | doctype | entity_name`
- **[DURATION]** 14s

**Beat 7.3**
- **[SCREEN]** Code from `consumer.py` lines 17–40 — `_dynamic_transform` function:
```python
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
```
- **[NARRATION]** This is `_dynamic_transform` — the entire transform engine. It loops through your DB Field Mapping rows, applies the three transform types, and returns a plain Python dict ready for `frappe.get_doc`. The last two lines set the ERPNext document name from `name_target_field`.
- **[HIGHLIGHT]** Highlight the three branches: `Constant`, `Value Map`, `else: Direct`. Then highlight the name-setting lines.
- **[DURATION]** 18s

**Beat 7.4**
- **[SCREEN]** ERPNext UI → ERP Kafka Bridge → Kafka Sync Log list view. Three entries visible, all Status = Success.
- **[NARRATION]** Every processed message gets a Kafka Sync Log entry — topic, DocType, entity ID, status, the raw payload, and a timestamp. For failures you also get the full Python traceback. This is your audit trail.
- **[HIGHLIGHT]** Columns: `topic`, `entity_type`, `entity_id`, `status = Success`, `processed_at`
- **[DURATION]** 16s

---

## SECTION 8 — Verification in ERPNext
**[DURATION: 45s total]**

---

**Beat 8.1**
- **[SCREEN]** ERPNext → Stock → Item → List view, filter `item_code like ITEM-00%`
- **[NARRATION]** Open the Item Master list and filter. All three items are there.
- **[HIGHLIGHT]** Three rows: ITEM-0011, ITEM-0012, ITEM-0013
- **[DURATION]** 8s

**Beat 8.2**
- **[SCREEN]** Click ITEM-0012 — Item form opens. Focus on the `Stock UOM` field.
- **[NARRATION]** Open ITEM-0012. The `Stock UOM` field shows `Meter` — not `Mtr`. The Value Map worked exactly as configured.
- **[HIGHLIGHT]** Large zoom on `Stock UOM = Meter`. Side annotation: Source had `uom = "Mtr"` → Value Map → `"Meter"`
- **[DURATION]** 12s

**Beat 8.3**
- **[SCREEN]** Back to list. Open ITEM-0011.
- **[NARRATION]** ITEM-0011 — Three Phase Energy Meter, `Stock UOM = Nos`, `Standard Rate = 2800`. Straight Direct mappings, exactly as in the source.
- **[HIGHLIGHT]** `item_name`, `stock_uom`, `standard_rate` fields
- **[DURATION]** 10s

**Beat 8.4**
- **[SCREEN]** Open ITEM-0013.
- **[NARRATION]** ITEM-0013 — AMC Charges Annual, `Item Group = Services`, `Standard Rate = 5000`. Different group, still correctly synced.
- **[HIGHLIGHT]** `item_group = Services`
- **[DURATION]** 8s

**Beat 8.5**
- **[SCREEN]** Terminal — quick bench verify command:
```bash
bench --site kalyan.com execute frappe.client.get_list \
  --kwargs '{"doctype":"Item","filters":[["item_code","like","ITEM-00%"]],"fields":["item_code","item_name","stock_uom","standard_rate"]}'
```
Output:
```
ITEM-0011 | Three Phase Energy Meter  | Nos   | 2800.0
ITEM-0012 | Armoured Cable 4x16mm     | Meter | 420.0
ITEM-0013 | AMC Charges Annual        | Nos   | 5000.0
```
- **[NARRATION]** You can also verify from the terminal. Clean output — all three items, ITEM-0012 showing `Meter`.
- **[HIGHLIGHT]** ITEM-0012 row, `Meter` value
- **[DURATION]** 7s

---

## SECTION 9 — Adding a New Mapping (No Code)
**[DURATION: 60s total]**

---

**Beat 9.1**
- **[SCREEN]** ERPNext → DB Source Config → New form
- **[NARRATION]** Say you now need to sync Customers from a production MySQL database. Step one: create a new DB Source Config.
- **[HIGHLIGHT]** Fill in: `Connection Name = Prod MySQL ERP`, `Database Type = MySQL`, `Host = 192.168.1.50`, `Port = 3306`, `Database Name = erp_prod`, `Username = readonly_user`
- **[DURATION]** 10s

**Beat 9.2**
- **[SCREEN]** Click Save → click Test Connection → green alert
- **[NARRATION]** Save and test the connection. Green alert means the credentials work and the MySQL driver can reach the host.
- **[HIGHLIGHT]** Green alert: `Connection successful!`
- **[DURATION]** 6s

**Beat 9.3**
- **[SCREEN]** ERPNext → DB Table Mapping → New form
- **[NARRATION]** Step two: DB Table Mapping. Route the `customer_master` table to the `erp.masters.customer` Kafka topic, targeting the ERPNext `Customer` doctype.
- **[HIGHLIGHT]** Fill: `Mapping Name = Customers - Prod MySQL`, `DB Source = Prod MySQL ERP`, `Source Table = customer_master`, `Primary Key Column = cust_code`, `Kafka Topic = erp.masters.customer`, `Target DocType = Customer`
- **[DURATION]** 12s

**Beat 9.4**
- **[SCREEN]** Field Mappings child table being filled row by row:

| Source Column | Target Field | Transform | Config |
|---|---|---|---|
| cust_code | name | Direct | |
| cust_name | customer_name | Direct | |
| cust_type | customer_type | Value Map | `{"RETAIL":"Individual","CORP":"Company"}` |
| territory | territory | Direct | |
| cust_group | customer_group | Constant | All Customer Groups |

- **[NARRATION]** Five field mapping rows. `cust_type` uses a Value Map to translate source codes to ERPNext customer types. `cust_group` uses a Constant because the source doesn't have a group column — we inject a default.
- **[HIGHLIGHT]** Value Map row for `cust_type`. Constant row for `cust_group` with annotation: "required ERPNext field not in source DB"
- **[DURATION]** 14s

**Beat 9.5**
- **[SCREEN]** Save the mapping. Then show the producer command:
```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.dynamic_producer.run \
  --kwargs '{"mapping_name": "Customers - Prod MySQL"}'
```
- **[NARRATION]** Save. Now run the producer targeting this new mapping. The same `run()` function, the same Python code — it reads the new mapping from the database and handles it.
- **[HIGHLIGHT]** `--kwargs '{"mapping_name": "Customers - Prod MySQL"}'`
- **[DURATION]** 10s

**Beat 9.6**
- **[SCREEN]** Show consumer command for customer topic:
```bash
bench --site kalyan.com execute erp_kafka_bridge.kafka.consumer.run_consumer_batch \
  --kwargs '{"topic_override": ["erp.masters.customer"], "idle_timeout": 6}'
```
- **[NARRATION]** Run the consumer on the customer topic. No Python written. Zero code changes to the producer or consumer scripts. The entire mapping was expressed as ERPNext UI configuration.
- **[HIGHLIGHT]** Text overlay: "0 lines of Python written for this new integration"
- **[DURATION]** 8s

---

## SECTION 10 — Outro & What's Next
**[DURATION: 20s total]**

---

**Beat 10.1**
- **[SCREEN]** Quick recap slide — three-column layout:
  - "Config layer" → DB Source Config + DB Table Mapping + DB Field Mapping
  - "Producer" → Reads DB, publishes raw rows
  - "Consumer" → Applies transforms, writes ERPNext
- **[NARRATION]** That's Phase 1 — a generic no-code sync pipeline between any SQL database and any ERPNext DocType, driven entirely by configuration.
- **[HIGHLIGHT]** Tick-mark each column as it's named
- **[DURATION]** 8s

**Beat 10.2**
- **[SCREEN]** Roadmap slide: Phase 2 items
  - Sales Invoice sync (multi-line items, tax tables)
  - Webhook-triggered producer (real-time instead of scheduled)
  - Kafka Dashboard in ERPNext — live offset lag, DLQ viewer
  - Scheduler hook integration via `hooks.py`
- **[NARRATION]** Phase 2 targets Sales Invoice sync — child tables add complexity — plus real-time webhook triggers so the producer fires on source DB inserts rather than a cron job. If you want to follow along, subscribe and check the repo link in the description.
- **[HIGHLIGHT]** "Sales Invoice sync" and "Webhook triggers" highlighted
- **[DURATION]** 12s

---

## CHAPTER TIMESTAMPS

```
0:00  Intro — What this solves and the stack overview
0:30  Architecture — Producer, Kafka, Consumer explained
1:30  ERPNext Config — Kafka Bridge Config (global settings)
1:52  ERPNext Config — DB Source Config and Test Connection
2:12  ERPNext Config — DB Table Mapping (table → topic → doctype)
2:44  ERPNext Config — DB Field Mapping (Direct / Constant / Value Map)
4:00  Source Database — SQLite schema and test rows
4:30  Running the Producer — bench execute and output walkthrough
5:30  Kafka Messages — Reading raw topic, why values are untransformed
6:00  Running the Consumer — batch mode, _dynamic_transform, Sync Log
7:00  Verification — ITEM-0012 stock_uom = Meter confirmed
7:45  Adding a New Mapping — Customer sync, no Python written
8:45  Outro — Phase 2 roadmap
```

---

## DESCRIPTION

```
Build a zero-code data sync pipeline from any SQL database into ERPNext using Apache Kafka.

In this tutorial we build and demo ERP Kafka Bridge — a Frappe app that lets you configure 
table-to-topic-to-doctype mappings entirely inside the ERPNext UI, with no custom Python per 
integration.

Covers:
• DB Source Config — connect SQLite, MySQL, PostgreSQL, or MSSQL
• DB Table Mapping — route source tables to Kafka topics and ERPNext doctypes
• DB Field Mapping — Direct copy, Constant injection, and Value Map translation
• Dynamic Producer — publishes raw rows and marks them to prevent re-sends
• Dynamic Consumer — applies transforms, inserts/updates ERPNext docs, logs to Kafka Sync Log
• Live demo: 3 items synced from SQLite, including a UOM translation (Mtr → Meter)
• Adding a second integration (Customer from MySQL) with zero code changes

Stack: Frappe v15 · ERPNext · confluent-kafka-python · SQLite / MySQL / PostgreSQL / MSSQL

GitHub repo link in comments.
```

---

## THUMBNAIL CONCEPT

A split-screen thumbnail: left half shows a terminal with `SENT key=ITEM-0012` and `[OK] erp.masters.item | Item | ITEM-0012` highlighted in green; right half shows the ERPNext Item form for ITEM-0012 with `Stock UOM = Meter` circled in green — with a bold center divider labelled "Apache Kafka" and the title text "Sync Any DB → ERPNext, No Code" at the top.
