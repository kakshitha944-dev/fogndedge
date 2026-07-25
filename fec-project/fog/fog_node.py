"""
fog_node.py
-----------
Virtual fog node sitting between the sensor fleet and the AWS cloud
backend. Responsibilities (kept deliberately at the "edge" so the
cloud never sees raw, noisy, high-frequency data):

  1. Subscribe to all sensor topics on the local MQTT broker.
  2. Edge-process each reading: maintain a rolling average per sensor,
     flag anomalies (values that jump further than a threshold from
     the rolling average), and de-duplicate near-identical successive
     readings to cut bandwidth to the cloud.
  3. Buffer processed readings and dispatch them to the cloud backend
     as a single batched HTTPS POST every DISPATCH_INTERVAL seconds,
     with retry-with-backoff so transient network issues at the edge
     don't lose data.

Environment variables:
    MQTT_BROKER_HOST   default "mosquitto"
    MQTT_BROKER_PORT   default 1883
    TOPIC_FILTER       default "fec/sensors/#"
    CLOUD_ENDPOINT     required - the API Gateway /ingest URL
    DISPATCH_INTERVAL  default 5 (seconds)
    ANOMALY_THRESHOLD  default 0.25 (fractional deviation from rolling avg)
"""

import json
import os
import threading
import time
from collections import defaultdict, deque

import paho.mqtt.client as mqtt
import requests

MQTT_BROKER_HOST = os.environ.get("MQTT_BROKER_HOST", "mosquitto")
MQTT_BROKER_PORT = int(os.environ.get("MQTT_BROKER_PORT", 1883))
TOPIC_FILTER = os.environ.get("TOPIC_FILTER", "fec/sensors/#")
CLOUD_ENDPOINT = os.environ.get("CLOUD_ENDPOINT", "")
DISPATCH_INTERVAL = float(os.environ.get("DISPATCH_INTERVAL", 5))
ANOMALY_THRESHOLD = float(os.environ.get("ANOMALY_THRESHOLD", 0.25))
ROLLING_WINDOW = 10

_buffer_lock = threading.Lock()
_buffer = []
_rolling = defaultdict(lambda: deque(maxlen=ROLLING_WINDOW))
_last_value = {}


def edge_process(reading: dict) -> dict:
    """Attach a rolling average and an anomaly flag; this is the
    'intelligence at the edge' that justifies having a fog layer at
    all rather than shipping raw data straight to the cloud."""
    key = reading["sensor_id"]
    history = _rolling[key]
    avg = sum(history) / len(history) if history else reading["value"]
    deviation = abs(reading["value"] - avg) / (abs(avg) + 1e-6)
    reading["rolling_avg"] = round(avg, 2)
    reading["anomaly"] = deviation > ANOMALY_THRESHOLD
    history.append(reading["value"])
    return reading


def is_duplicate(reading: dict) -> bool:
    """Drop near-identical successive readings from the same sensor to
    reduce the volume of data forwarded to the cloud (a core fog-computing
    motivation: filter at the edge, not the cloud)."""
    key = reading["sensor_id"]
    prev = _last_value.get(key)
    _last_value[key] = reading["value"]
    if prev is None:
        return False
    return abs(reading["value"] - prev) < 1e-3


def on_message(client, userdata, msg):
    try:
        reading = json.loads(msg.payload.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        print(f"[fog] dropped malformed message on {msg.topic}")
        return

    if is_duplicate(reading):
        return

    processed = edge_process(reading)
    with _buffer_lock:
        _buffer.append(processed)

    if processed["anomaly"]:
        print(f"[fog] ANOMALY detected: {processed}")


def dispatch_loop(stop_event: threading.Event):
    session = requests.Session()
    while not stop_event.is_set():
        stop_event.wait(DISPATCH_INTERVAL)
        with _buffer_lock:
            if not _buffer:
                continue
            batch = list(_buffer)
            _buffer.clear()

        payload = {"fog_node_id": "fog-01", "readings": batch}
        _send_with_retry(session, payload)


def _send_with_retry(session: requests.Session, payload: dict, max_attempts: int = 3):
    if not CLOUD_ENDPOINT:
        print("[fog] CLOUD_ENDPOINT not set - skipping dispatch, would have sent:",
              len(payload["readings"]), "readings")
        return

    for attempt in range(1, max_attempts + 1):
        try:
            resp = session.post(CLOUD_ENDPOINT, json=payload, timeout=5)
            resp.raise_for_status()
            print(f"[fog] dispatched batch of {len(payload['readings'])} readings "
                  f"-> {resp.status_code}")
            return
        except requests.RequestException as exc:
            wait = 2 ** attempt
            print(f"[fog] dispatch attempt {attempt} failed ({exc}); retrying in {wait}s")
            time.sleep(wait)
    print("[fog] giving up on batch after max retries; readings dropped")


def main():
    client = mqtt.Client(client_id="fog-node-01", protocol=mqtt.MQTTv311)
    client.on_message = on_message
    client.connect(MQTT_BROKER_HOST, MQTT_BROKER_PORT, keepalive=60)
    client.subscribe(TOPIC_FILTER, qos=0)
    client.loop_start()

    stop_event = threading.Event()
    dispatcher = threading.Thread(target=dispatch_loop, args=(stop_event,), daemon=True)
    dispatcher.start()

    print(f"[fog] listening on {TOPIC_FILTER} @ {MQTT_BROKER_HOST}:{MQTT_BROKER_PORT}, "
          f"dispatching every {DISPATCH_INTERVAL}s to {CLOUD_ENDPOINT or '(not configured)'}")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        stop_event.set()
        dispatcher.join(timeout=2)
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
