"""
processor_handler.py
---------------------
SQS-triggered. Lambda auto-scales the number of concurrent invocations
with queue depth (up to ReservedConcurrentExecutions in template.yaml),
which is the core "scalable backend" mechanism for this layer -- no
server, no fixed capacity, throughput follows load automatically.

Each SQS record is one sensor reading (already edge-processed by the
fog node: rolling_avg + anomaly flag attached). We persist it into
DynamoDB keyed by (sensor_type, timestamp) so the query layer can do
efficient range queries per sensor type.
"""

import json
import os

import boto3

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(os.environ["TABLE_NAME"])


def handler(event, context):
    failures = []

    for record in event["Records"]:
        try:
            reading = json.loads(record["body"])
            table.put_item(Item={
                "sensor_type": reading["sensor_type"],
                "timestamp": reading["timestamp"],
                "sensor_id": reading.get("sensor_id", "unknown"),
                "fog_node_id": reading.get("fog_node_id", "unknown"),
                "value": _to_decimal(reading["value"]),
                "unit": reading.get("unit", ""),
                "rolling_avg": _to_decimal(reading.get("rolling_avg", reading["value"])),
                "anomaly": bool(reading.get("anomaly", False)),
            })
        except Exception as exc:  # noqa: BLE001 - report per-record failure to SQS
            print(f"[processor] failed to process record {record.get('messageId')}: {exc}")
            failures.append({"itemIdentifier": record["messageId"]})

    # Partial batch failure response: SQS will only retry the failed messages
    return {"batchItemFailures": failures}


def _to_decimal(value):
    from decimal import Decimal
    return Decimal(str(value))
