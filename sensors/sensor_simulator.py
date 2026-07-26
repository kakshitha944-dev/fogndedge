"""
sensor_simulator.py
--------------------
Simulates a fleet of environmental IoT sensors (temperature, humidity,
CO2, air quality/PM2.5, noise). Each sensor runs in its own thread and
publishes JSON readings to an MQTT broker at its configured frequency,
using a bounded random-walk so readings look realistic rather than
uniformly random.

Usage:
    python sensor_simulator.py --config config.yaml
"""

import argparse
import json
import random
import threading
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
import yaml


class Sensor:
    """A single simulated sensor that publishes readings on its own cadence."""

    def __init__(self, cfg: dict, client: mqtt.Client, topic_prefix: str):
        self.id = cfg["id"]
        self.type = cfg["type"]
        self.unit = cfg["unit"]
        self.min = cfg["min"]
        self.max = cfg["max"]
        self.frequency = cfg["frequency_seconds"]
        self.client = client
        self.topic = f"{topic_prefix}/{self.type}/{self.id}"
        # start the random walk at the midpoint of the sensor's range
        self.value = (self.min + self.max) / 2

    def _next_value(self) -> float:
        """Bounded random walk: small step, clamped to [min, max]."""
        step = (self.max - self.min) * 0.03
        self.value += random.uniform(-step, step)
        self.value = max(self.min, min(self.max, self.value))
        return round(self.value, 2)

    def run(self, stop_event: threading.Event):
        while not stop_event.is_set():
            reading = {
                "sensor_id": self.id,
                "sensor_type": self.type,
                "value": self._next_value(),
                "unit": self.unit,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            self.client.publish(self.topic, json.dumps(reading), qos=0)
            print(f"[sensor:{self.id}] published -> {reading}")
            stop_event.wait(self.frequency)


def load_config(path: str) -> dict:
    with open(path, "r") as f:
        return yaml.safe_load(f)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config.yaml")
    args = parser.parse_args()

    cfg = load_config(args.config)

    client = mqtt.Client(client_id="sensor-fleet", protocol=mqtt.MQTTv311)
    client.connect(cfg["mqtt"]["broker_host"], cfg["mqtt"]["broker_port"], keepalive=60)
    client.loop_start()

    stop_event = threading.Event()
    threads = []
    for sensor_cfg in cfg["sensors"]:
        sensor = Sensor(sensor_cfg, client, cfg["mqtt"]["topic_prefix"])
        t = threading.Thread(target=sensor.run, args=(stop_event,), daemon=True)
        threads.append(t)
        t.start()

    print(f"Started {len(threads)} simulated sensors. Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        stop_event.set()
        for t in threads:
            t.join(timeout=2)
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
