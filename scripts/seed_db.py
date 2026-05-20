"""
seed_db.py — Create and populate a local SQLite database simulating an Oracle V1 ERP.

Creates:
  - customers  (5 rows)
  - items      (10 rows)
  - invoices   (20 rows)
  - invoice_lines (~50 rows, 1-4 per invoice)

Usage:
  python scripts/seed_db.py
  # Creates ./local_erp.db in the current directory
"""

import sqlite3
import uuid
from datetime import date, timedelta
import random

DB_PATH = "local_erp.db"

CUSTOMERS = [
    ("CUST-0001", "Kalyan Industries Ltd",    True,  "Wholesale",   "India", "9876543210", "kalyan@example.com"),
    ("CUST-0002", "Meera Textiles",           False, "Retail",      "India", "9823456701", "meera@example.com"),
    ("CUST-0003", "Sai Distributors Pvt Ltd", True,  "Government",  "India", "9712345678", "sai@example.com"),
    ("CUST-0004", "Ravi Electronics",         False, "Retail",      "India", "9634567890", "ravi@example.com"),
    ("CUST-0005", "Bharat Agro Exports",      True,  "Wholesale",   "India", "9545678901", "bharat@example.com"),
]

ITEMS = [
    ("ITEM-0001", "Copper Wire 2.5mm",  "Products",   "Kg",  True,  450.00,  "Electrical copper wire 2.5mm"),
    ("ITEM-0002", "PVC Conduit 25mm",   "Products",   "Mtr", True,  85.00,   "PVC electrical conduit 25mm dia"),
    ("ITEM-0003", "MCB 32A Single",     "Products",   "Nos", True,  320.00,  "Miniature circuit breaker 32A 1P"),
    ("ITEM-0004", "LED Bulb 9W",        "Products",   "Nos", True,  95.00,   "LED bulb 9W warm white"),
    ("ITEM-0005", "DB Box 8-way",       "Products",   "Nos", True,  680.00,  "Distribution box 8-way metal"),
    ("ITEM-0006", "Installation Charge","Services",   "Nos", False, 1200.00, "Electrician installation service"),
    ("ITEM-0007", "Copper Wire 4mm",    "Products",   "Kg",  True,  720.00,  "Electrical copper wire 4mm"),
    ("ITEM-0008", "Switch 6A",          "Products",   "Nos", True,  65.00,   "Modular switch 6A"),
    ("ITEM-0009", "Socket 6A",          "Products",   "Nos", True,  75.00,   "Modular socket 6A"),
    ("ITEM-0010", "Cable Tray 50x25",   "Products",   "Mtr", True,  210.00,  "Perforated cable tray 50x25mm"),
]


def random_date(days_back=90):
    d = date.today() - timedelta(days=random.randint(1, days_back))
    return d.strftime("%Y-%m-%d")


def seed():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.executescript("""
    DROP TABLE IF EXISTS invoice_lines;
    DROP TABLE IF EXISTS invoices;
    DROP TABLE IF EXISTS items;
    DROP TABLE IF EXISTS customers;

    CREATE TABLE customers (
        cust_code   TEXT PRIMARY KEY,
        cust_name   TEXT NOT NULL,
        is_company  INTEGER DEFAULT 1,
        cust_group  TEXT,
        territory   TEXT DEFAULT 'India',
        mobile      TEXT,
        email       TEXT
    );

    CREATE TABLE items (
        item_code     TEXT PRIMARY KEY,
        item_name     TEXT NOT NULL,
        item_group    TEXT,
        uom           TEXT DEFAULT 'Nos',
        is_stock_item INTEGER DEFAULT 1,
        standard_rate REAL DEFAULT 0,
        description   TEXT
    );

    CREATE TABLE invoices (
        id          TEXT PRIMARY KEY,
        inv_date    TEXT NOT NULL,
        due_date    TEXT NOT NULL,
        cust_code   TEXT NOT NULL REFERENCES customers(cust_code),
        currency    TEXT DEFAULT 'INR',
        published   INTEGER DEFAULT 0
    );

    CREATE TABLE invoice_lines (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        invoice_id  TEXT NOT NULL REFERENCES invoices(id),
        item_code   TEXT NOT NULL REFERENCES items(item_code),
        qty         REAL DEFAULT 1,
        unit_price  REAL DEFAULT 0
    );
    """)

    cur.executemany(
        "INSERT INTO customers VALUES (?,?,?,?,?,?,?)",
        CUSTOMERS
    )

    cur.executemany(
        "INSERT INTO items VALUES (?,?,?,?,?,?,?)",
        ITEMS
    )

    item_codes = [i[0] for i in ITEMS]
    cust_codes  = [c[0] for c in CUSTOMERS]

    invoices = []
    lines    = []

    for _ in range(20):
        inv_id   = str(uuid.uuid4())
        inv_date = random_date(90)
        due_date = (date.fromisoformat(inv_date) + timedelta(days=30)).strftime("%Y-%m-%d")
        cust     = random.choice(cust_codes)
        invoices.append((inv_id, inv_date, due_date, cust, "INR", 0))

        for _ in range(random.randint(1, 4)):
            lines.append((
                inv_id,
                random.choice(item_codes),
                round(random.uniform(1, 20), 2),
                round(random.uniform(50, 2000), 2),
            ))

    cur.executemany(
        "INSERT INTO invoices VALUES (?,?,?,?,?,?)",
        invoices
    )
    cur.executemany(
        "INSERT INTO invoice_lines (invoice_id, item_code, qty, unit_price) VALUES (?,?,?,?)",
        lines
    )

    conn.commit()
    conn.close()

    print(f"[seed_db] Created {DB_PATH}")
    print(f"  customers    : {len(CUSTOMERS)}")
    print(f"  items        : {len(ITEMS)}")
    print(f"  invoices     : {len(invoices)}")
    print(f"  invoice_lines: {len(lines)}")


if __name__ == "__main__":
    seed()
