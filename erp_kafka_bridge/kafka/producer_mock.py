"""
Mock producer simulating Oracle V1 ERP data.
Use locally when Oracle DB is not available.

Run with:
  python apps/erp_kafka_bridge/erp_kafka_bridge/kafka/producer_mock.py
"""

import json
import random
import time
import uuid
from datetime import date, timedelta

from confluent_kafka import Producer

BOOTSTRAP_SERVERS = "localhost:9092"

producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})


def random_date(days_back=180):
    d = date.today() - timedelta(days=random.randint(0, days_back))
    return d.strftime("%Y-%m-%d")


def fake_customer():
    i = random.randint(1, 200)
    return {
        "CUST_CODE": f"CUST-{i:04d}",
        "CUST_NAME": f"Test Customer {i}",
        "IS_COMPANY": random.choice([True, False]),
        "CUST_GROUP": random.choice(["Retail", "Wholesale", "Government"]),
        "TERRITORY": "India",
        "MOBILE": f"9{random.randint(100000000, 999999999)}",
        "EMAIL": f"customer{i}@example.com",
    }


def fake_item():
    i = random.randint(1, 100)
    return {
        "ITEM_CODE": f"ITEM-{i:04d}",
        "ITEM_NAME": f"Product {i}",
        "ITEM_GROUP": random.choice(["Products", "Services", "Raw Material"]),
        "UOM": random.choice(["Nos", "Kg", "Ltr"]),
        "IS_STOCK_ITEM": True,
        "STANDARD_RATE": round(random.uniform(50, 5000), 2),
        "DESCRIPTION": f"Description for product {i}",
    }


def fake_invoice():
    cust_id = random.randint(1, 200)
    inv_date = random_date()
    lines = [
        {
            "ITEM_CODE": f"ITEM-{random.randint(1,100):04d}",
            "QTY": random.randint(1, 20),
            "UNIT_PRICE": round(random.uniform(50, 2000), 2),
        }
        for _ in range(random.randint(1, 5))
    ]
    return {
        "id": str(uuid.uuid4()),
        "INV_DATE": inv_date,
        "DUE_DATE": inv_date,
        "CUST_CODE": f"CUST-{cust_id:04d}",
        "CURRENCY": "INR",
        "lines": lines,
    }


def publish(topic, key, payload):
    producer.produce(
        topic,
        key=str(key).encode(),
        value=json.dumps(payload).encode(),
    )
    producer.flush()
    print(f"  [{topic}] {key}")


if __name__ == "__main__":
    print("Mock producer running. Sends mixed messages every 2s. Ctrl+C to stop.\n")

    cycle = 0
    while True:
        cycle += 1

        # Every 10 cycles send a customer and item master
        if cycle % 10 == 1:
            c = fake_customer()
            publish("erp.masters.customer", c["CUST_CODE"], c)
            item = fake_item()
            publish("erp.masters.item", item["ITEM_CODE"], item)

        # Every cycle send a sales invoice
        inv = fake_invoice()
        publish("erp.sales_invoices", inv["id"], inv)

        time.sleep(2)
