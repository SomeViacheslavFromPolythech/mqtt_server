#!/usr/bin/env python3
"""Publish a deterministic 30-event variant-2 scenario and emulate its LED agent."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
import os
import time
import uuid

from greenhouse_service import parse_utc, utc_text


SCENARIO = (
    ("normal", (45, 50, 42, 38, 35, 44, 32, 48, 41, 37)),
    ("dry", (25, 27, 24, 22, 18, 19, 26, 29, 21, 28)),
    ("recovery", (35, 38, 42, 45, 45, 38, 36, 44, 50, 43)),
)


class SimulatedGreenhouse:
    def __init__(self, client, device_id: str):
        self.client = client
        self.device_id = device_id
        self.watering = False
        self.command_results: dict[str, dict] = {}
        self.connected = False

    @property
    def command_topic(self) -> str:
        return f"pzir/course/{self.device_id}/command"

    @property
    def ack_topic(self) -> str:
        return f"pzir/course/{self.device_id}/ack"

    def on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            logging.error("MQTT connection failed: %s", reason_code)
            return
        client.subscribe((self.command_topic, 1))
        self.connected = True
        logging.info("Simulator subscribed to %s", self.command_topic)

    def on_message(self, client, userdata, message) -> None:
        try:
            command = json.loads(message.payload.decode("utf-8"))
            if (
                message.topic != self.command_topic
                or command.get("schema_version") != 1
                or command.get("device_id") != self.device_id
            ):
                raise ValueError("command topic or device_id mismatch")
            command_id = str(uuid.UUID(command["command_id"]))
            if command_id in self.command_results:
                ack = self.command_results[command_id]
            else:
                now = datetime.now(timezone.utc)
                expires_at = parse_utc(command.get("expires_at"), "expires_at")
                issued_at = parse_utc(command.get("issued_at"), "issued_at")
                action = command.get("action")
                if expires_at <= issued_at or now > expires_at:
                    status = "expired"
                elif action == "watering_on":
                    self.watering = True
                    status = "applied"
                elif action == "watering_off":
                    self.watering = False
                    status = "applied"
                else:
                    status = "unknown"
                ack = {
                    "schema_version": 1,
                    "command_id": command_id,
                    "device_id": self.device_id,
                    "status": status,
                    "ack_at": utc_text(now),
                }
                self.command_results[command_id] = ack

            client.publish(self.ack_topic, json.dumps(ack, separators=(",", ":")), qos=1)
            logging.info("Simulated watering %s; ACK %s",
                         "on" if self.watering else "off", ack["status"])
        except (KeyError, TypeError, ValueError, UnicodeDecodeError) as exc:
            logging.warning("Rejected simulator command: %s", exc)


def run() -> None:
    try:
        import paho.mqtt.client as mqtt
    except ImportError as exc:
        raise SystemExit("Install service dependencies: python -m pip install -r requirements.txt") from exc

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mqtt-host", default=os.environ.get("MQTT_HOST", "127.0.0.1"))
    parser.add_argument("--mqtt-port", type=int, default=int(os.environ.get("MQTT_PORT", "1883")))
    parser.add_argument("--device-id", default="greenhouse-sim-01")
    parser.add_argument("--interval", type=float, default=1.1)
    args = parser.parse_args()
    if args.interval < 1:
        parser.error("--interval must be at least one second to keep event timestamps ordered")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"sim-{args.device_id}",
    )
    device = SimulatedGreenhouse(client, args.device_id)
    client.on_connect = device.on_connect
    client.on_message = device.on_message
    telemetry_topic = f"pzir/course/{args.device_id}/telemetry"

    try:
        client.connect(args.mqtt_host, args.mqtt_port, keepalive=60)
        client.loop_start()
        deadline = time.monotonic() + 10
        while not device.connected and time.monotonic() < deadline:
            time.sleep(0.05)
        if not device.connected:
            raise RuntimeError("simulator could not connect to MQTT broker")

        sequence = 0
        for mode, readings in SCENARIO:
            for value in readings:
                sequence += 1
                event = {
                    "schema_version": 1,
                    "event_id": str(uuid.uuid4()),
                    "device_id": args.device_id,
                    "observed_at": utc_text(),
                    "metric": "soil_moisture",
                    "value": value,
                    "unit": "%",
                    "source": "simulated",
                }
                info = client.publish(
                    telemetry_topic,
                    json.dumps(event, separators=(",", ":")),
                    qos=1,
                    retain=False,
                )
                if info.rc != mqtt.MQTT_ERR_SUCCESS:
                    raise RuntimeError(f"MQTT publish failed with status {info.rc}")
                info.wait_for_publish(timeout=5)
                logging.info("Event %02d/30 mode=%s moisture=%d%% event_id=%s",
                             sequence, mode, value, event["event_id"])
                time.sleep(args.interval)
        logging.info("Published the full 30-event scenario")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    run()
