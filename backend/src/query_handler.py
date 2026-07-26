"""
query_handler.py
------------------
HTTP API GET /data?sensor_type=temperature&limit=50

Returns the most recent readings for a given sensor type (or, if no
sensor_type is given, the latest readings across all five types) so
the dashboard can render per-sensor time series.
"""

import json
import os
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(os.environ["TABLE_NAME"])

KNOWN_TYPES = ["temperature", "humidity", "co2", "air_quality", "noise"]


def handler(event, context):
    params = (event.get("queryStringParameters") or {})
    sensor_type = params.get("sensor_type")
    limit = int(params.get("limit", 50))

    if sensor_type:
        items = _query_type(sensor_type, limit)
        return _response(200, {sensor_type: items})

    # No type specified: return the latest `limit` readings for every sensor type
    result = {t: _query_type(t, limit) for t in KNOWN_TYPES}
    return _response(200, result)


def _query_type(sensor_type: str, limit: int):
    resp = table.query(
        KeyConditionExpression=Key("sensor_type").eq(sensor_type),
        ScanIndexForward=False,   # newest first
        Limit=limit,
    )
    items = resp.get("Items", [])
    items.reverse()  # chronological order for charting
    return [_clean(i) for i in items]


def _clean(item: dict) -> dict:
    return {
        "timestamp": item["timestamp"],
        "sensor_id": item.get("sensor_id"),
        "value": float(item["value"]) if isinstance(item.get("value"), Decimal) else item.get("value"),
        "unit": item.get("unit"),
        "rolling_avg": float(item["rolling_avg"]) if isinstance(item.get("rolling_avg"), Decimal) else item.get("rolling_avg"),
        "anomaly": item.get("anomaly", False),
    }


def _response(status_code, body_dict):
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"},
        "body": json.dumps(body_dict),
    }
