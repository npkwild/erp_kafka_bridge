app_name = "erp_kafka_bridge"
app_title = "ERP Kafka Bridge"
app_publisher = "FaircodeNext Private Limited"
app_description = "V1 ERP to ERPNext data pipeline via Apache Kafka"
app_email = "nakul@faircodetech.com"
app_license = "MIT"

app_include_css = []
app_include_js = []

website_route_rules = [
    {"from_route": "/kafka-dashboard/<path:app_path>", "to_route": "kafka-dashboard"},
    {"from_route": "/kafka-dashboard", "to_route": "kafka-dashboard"},
]

scheduler_events = {
    "all": [],
    "daily": [],
    "hourly": [],
    "weekly": [],
    "monthly": [],
}

fixtures = []

commands = ["erp_kafka_bridge.commands"]
