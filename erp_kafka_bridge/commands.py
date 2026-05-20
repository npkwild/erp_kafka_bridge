import click
# pyrefly: ignore [missing-import]
import frappe


@click.command("kafka-worker")
@click.option("--site", required=True, help="Frappe site name")
@click.option("--topic", multiple=True, default=None, help="Override topics (optional)")
def kafka_worker(site, topic):
    """Run the Kafka consumer worker for ERP bridge"""
    frappe.init(site=site)
    frappe.connect()
    from erp_kafka_bridge.kafka.consumer import run_consumer
    run_consumer(topic_override=list(topic) if topic else None)
