"""
ingest_handler.py
------------------
HTTP API POST /ingest

Receives a batch payload from a fog node:
    { "fog_node_id": "fog-01", "readings": [ {...}, {...}, ... ] }

Pushes each reading onto SQS individually so the downstream processor
can scale out per-message and a single bad record doesn't block the
rest of the batch. This is the decoupling point that lets the backend
absorb traffic spikes without the fog node blocking on the database.
"""

import json
import os

import boto3

sqs = boto3.client("sqs")
QUEUE_URL = os.environ["QUEUE_URL"]


def handler(event, context):
    try:
        body = json.loads(event.get("body") or "{}")
    except json.JSONDecodeError:
        return _response(400, {"error": "invalid JSON body"})

    readings = body.get("readings", [])
    fog_node_id = body.get("fog_node_id", "unknown")

    if not readings:
        return _response(400, {"error": "no readings in payload"})

    sent = 0
    for reading in readings:
        reading["fog_node_id"] = fog_node_id
        sqs.send_message(QueueUrl=QUEUE_URL, MessageBody=json.dumps(reading))
        sent += 1

    return _response(202, {"queued": sent})


def _response(status_code, body_dict):
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body_dict),
    }
