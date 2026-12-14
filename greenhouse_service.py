#!/usr/bin/env python3
"""Local MQTT processor, SQLite history, watering policy, and HTTP dashboard."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import math
import os
from pathlib import Path
import re
import sqlite3
import threading
import uuid
from urllib.parse import parse_qs, urlsplit


DEVICE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
TELEMETRY_TOPIC = re.compile(r"^pzir/course/([A-Za-z0-9][A-Za-z0-9._-]{0,63})/telemetry$")
ACK_TOPIC = re.compile(r"^pzir/course/([A-Za-z0-9][A-Za-z0-9._-]{0,63})/ack$")
ALLOWED_SOURCES = {"sensor", "modeled_adc", "simulated"}
MAX_PAYLOAD_BYTES = 1024
MAX_EVENT_AGE = timedelta(minutes=10)
MAX_FUTURE_SKEW = timedelta(minutes=5)
COMMAND_TTL = timedelta(seconds=10)
COMMAND_CLOCK_SKEW = timedelta(seconds=5)
MAX_EVENTS_PER_DEVICE = 100
MAX_COMMANDS_PER_DEVICE = 100


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def utc_text(value: datetime | None = None) -> str:
    value = value or utc_now()
    if value.tzinfo is None:
        raise ValueError("timestamp must include a timezone")
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )


def parse_utc(value: object, field: str) -> datetime:
    if not isinstance(value, str) or not value.endswith("Z"):
        raise ValueError(f"{field} must be an RFC3339 UTC timestamp ending in Z")
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as exc:
        raise ValueError(f"{field} is not a valid timestamp") from exc
    if parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{field} must be UTC")
    return parsed.astimezone(timezone.utc)


def _decode_object(payload: bytes | str) -> dict:
    if isinstance(payload, bytes):
        if len(payload) > MAX_PAYLOAD_BYTES:
            raise ValueError("payload exceeds 1024-byte limit")
        try:
            payload = payload.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError("payload must be UTF-8") from exc
    elif not isinstance(payload, str):
        raise ValueError("payload must be bytes or text")
    elif len(payload.encode("utf-8")) > MAX_PAYLOAD_BYTES:
        raise ValueError("payload exceeds 1024-byte limit")

    try:
        value = json.loads(payload)
    except json.JSONDecodeError as exc:
        raise ValueError("payload is not valid JSON") from exc
    if not isinstance(value, dict):
        raise ValueError("payload must be a JSON object")
    return value


def validate_telemetry(
    payload: bytes | str, topic: str, now: datetime | None = None
) -> dict:
    event = _decode_object(payload)
    required = {
        "schema_version",
        "event_id",
        "device_id",
        "observed_at",
        "metric",
        "value",
        "unit",
        "source",
    }
    if set(event) != required:
        raise ValueError("telemetry fields do not match schema version 1")
    if type(event["schema_version"]) is not int or event["schema_version"] != 1:
        raise ValueError("unsupported schema_version")

    device_id = event["device_id"]
    if not isinstance(device_id, str) or not DEVICE_ID_PATTERN.fullmatch(device_id):
        raise ValueError("invalid device_id")
    match = TELEMETRY_TOPIC.fullmatch(topic)
    if match is None or match.group(1) != device_id:
        raise ValueError("MQTT topic and payload device_id do not match")

    try:
        parsed_id = uuid.UUID(event["event_id"])
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("event_id must be a UUID") from exc
    if str(parsed_id) != event["event_id"].lower():
        raise ValueError("event_id must use canonical UUID notation")

    observed_at = parse_utc(event["observed_at"], "observed_at")
    current_time = now or utc_now()
    if current_time.tzinfo is None:
        raise ValueError("validation time must include a timezone")
    current_time = current_time.astimezone(timezone.utc)
    if observed_at > current_time + MAX_FUTURE_SKEW:
        raise ValueError("observed_at is too far in the future")
    if observed_at < current_time - MAX_EVENT_AGE:
        raise ValueError("telemetry event is stale")

    if event["metric"] != "soil_moisture" or event["unit"] != "%":
        raise ValueError("variant 2 requires metric=soil_moisture and unit=%")
    value = event["value"]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("value must be numeric")
    if not math.isfinite(value) or not 0 <= value <= 100:
        raise ValueError("soil moisture value must be between 0 and 100")
    if not isinstance(event["source"], str) or event["source"] not in ALLOWED_SOURCES:
        raise ValueError("unsupported source")

    return {
        **event,
        "value": float(value),
        "observed_at": utc_text(observed_at),
    }


def validate_ack(payload: bytes | str, topic: str, now: datetime | None = None) -> dict:
    ack = _decode_object(payload)
    required = {"schema_version", "command_id", "device_id", "status", "ack_at"}
    if set(ack) != required:
        raise ValueError("ACK fields do not match schema version 1")
    if type(ack["schema_version"]) is not int or ack["schema_version"] != 1:
        raise ValueError("unsupported ACK schema_version")
    device_id = ack["device_id"]
    if not isinstance(device_id, str) or not DEVICE_ID_PATTERN.fullmatch(device_id):
        raise ValueError("invalid ACK device_id")
    match = ACK_TOPIC.fullmatch(topic)
    if match is None or match.group(1) != device_id:
        raise ValueError("ACK topic and payload device_id do not match")
    try:
        command_id = uuid.UUID(ack["command_id"])
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("command_id must be a UUID") from exc
    if str(command_id) != ack["command_id"].lower():
        raise ValueError("command_id must use canonical UUID notation")
    if not isinstance(ack["status"], str) or ack["status"] not in {
        "applied", "expired", "unknown"
    }:
        raise ValueError("invalid application ACK status")
    ack_time = parse_utc(ack["ack_at"], "ack_at")
    current_time = now or utc_now()
    if ack_time > current_time.astimezone(timezone.utc) + MAX_FUTURE_SKEW:
        raise ValueError("ack_at is too far in the future")
    return {**ack, "ack_at": utc_text(ack_time)}


class GreenhouseStore:
    """Thread-safe SQLite storage and variant-2 state machine."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._db = sqlite3.connect(self.path, check_same_thread=False, timeout=5)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA foreign_keys = ON")
        self._db.execute("PRAGMA journal_mode = WAL")
        self._create_schema()
        self._prune_existing_events()

    def _create_schema(self) -> None:
        with self._lock:
            self._db.executescript(
                """
                CREATE TABLE IF NOT EXISTS devices (
                    device_id TEXT PRIMARY KEY,
                    watering_state TEXT NOT NULL DEFAULT 'off',
                    control_mode TEXT NOT NULL DEFAULT 'automatic',
                    dry_streak INTEGER NOT NULL DEFAULT 0,
                    latest_event_id TEXT,
                    latest_observed_at TEXT,
                    latest_value REAL,
                    latest_unit TEXT,
                    latest_source TEXT,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS events (
                    event_id TEXT PRIMARY KEY,
                    device_id TEXT NOT NULL REFERENCES devices(device_id),
                    schema_version INTEGER NOT NULL,
                    observed_at TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    metric TEXT NOT NULL,
                    value REAL NOT NULL,
                    unit TEXT NOT NULL,
                    source TEXT NOT NULL,
                    topic TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS events_device_time
                    ON events(device_id, observed_at);
                CREATE TABLE IF NOT EXISTS commands (
                    command_id TEXT PRIMARY KEY,
                    device_id TEXT NOT NULL REFERENCES devices(device_id),
                    action TEXT NOT NULL,
                    status TEXT NOT NULL,
                    issued_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    ack_at TEXT,
                    payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS commands_device_time
                    ON commands(device_id, issued_at);
                """
            )
            device_columns = {
                row["name"] for row in self._db.execute("PRAGMA table_info(devices)")
            }
            if "control_mode" not in device_columns:
                self._db.execute(
                    "ALTER TABLE devices ADD COLUMN control_mode "
                    "TEXT NOT NULL DEFAULT 'automatic'"
                )
                self._db.commit()

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def _prune_existing_events(self) -> None:
        with self._lock, self._db:
            device_ids = self._db.execute(
                "SELECT DISTINCT device_id FROM events"
            ).fetchall()
            for row in device_ids:
                self._prune_event_history(row["device_id"])

    def _prune_event_history(self, device_id: str) -> None:
        self._db.execute(
            """
            DELETE FROM events
            WHERE rowid IN (
                SELECT rowid FROM events WHERE device_id = ?
                ORDER BY observed_at DESC, rowid DESC
                LIMIT -1 OFFSET ?
            )
            """,
            (device_id, MAX_EVENTS_PER_DEVICE),
        )

    def _prune_history(self, device_id: str) -> None:
        self._prune_event_history(device_id)
        self._db.execute(
            """
            DELETE FROM commands
            WHERE rowid IN (
                SELECT rowid FROM commands WHERE device_id = ?
                ORDER BY rowid DESC
                LIMIT -1 OFFSET ?
            )
            """,
            (device_id, MAX_COMMANDS_PER_DEVICE),
        )

    def process_telemetry(
        self,
        payload: bytes | str,
        topic: str,
        now: datetime | None = None,
    ) -> dict:
        event = validate_telemetry(payload, topic, now)
        received_at = utc_text(now)
        command = None
        out_of_order = False

        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute(
                    "INSERT OR IGNORE INTO devices(device_id, updated_at) VALUES (?, ?)",
                    (event["device_id"], received_at),
                )
                inserted = self._db.execute(
                    """
                    INSERT OR IGNORE INTO events(
                        event_id, device_id, schema_version, observed_at,
                        received_at, metric, value, unit, source, topic
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event["event_id"],
                        event["device_id"],
                        event["schema_version"],
                        event["observed_at"],
                        received_at,
                        event["metric"],
                        event["value"],
                        event["unit"],
                        event["source"],
                        topic,
                    ),
                ).rowcount
                if inserted == 0:
                    self._db.commit()
                    return {"duplicate": True, "command": None}

                state = self._db.execute(
                    """
                    SELECT watering_state, control_mode, dry_streak,
                           latest_observed_at
                    FROM devices WHERE device_id = ?
                    """,
                    (event["device_id"],),
                ).fetchone()
                if (
                    state["latest_observed_at"] is not None
                    and event["observed_at"] < state["latest_observed_at"]
                ):
                    out_of_order = True
                    self._prune_history(event["device_id"])
                    self._db.commit()
                else:
                    watering_state = state["watering_state"]
                    dry_streak = state["dry_streak"]
                    action = None

                    if state["control_mode"] == "automatic":
                        if watering_state == "off":
                            dry_streak = dry_streak + 1 if event["value"] < 30 else 0
                            if dry_streak >= 3:
                                watering_state = "on"
                                dry_streak = 0
                                action = "watering_on"
                        else:
                            dry_streak = 0
                            if event["value"] > 40:
                                watering_state = "off"
                                action = "watering_off"
                    else:
                        dry_streak = 0

                    self._db.execute(
                        """
                        UPDATE devices
                        SET watering_state = ?, dry_streak = ?,
                            latest_event_id = ?, latest_observed_at = ?,
                            latest_value = ?, latest_unit = ?, latest_source = ?,
                            updated_at = ?
                        WHERE device_id = ?
                        """,
                        (
                            watering_state,
                            dry_streak,
                            event["event_id"],
                            event["observed_at"],
                            event["value"],
                            event["unit"],
                            event["source"],
                            received_at,
                            event["device_id"],
                        ),
                    )

                    if action is not None:
                        issued_at = utc_text(now)
                        expires_at = utc_text(
                            (now or utc_now()) + COMMAND_TTL
                        )
                        command = {
                            "schema_version": 1,
                            "command_id": str(uuid.uuid4()),
                            "device_id": event["device_id"],
                            "action": action,
                            "issued_at": issued_at,
                            "expires_at": expires_at,
                        }
                        self._db.execute(
                            """
                            INSERT INTO commands(
                                command_id, device_id, action, status,
                                issued_at, expires_at, payload
                            ) VALUES (?, ?, ?, 'created', ?, ?, ?)
                            """,
                            (
                                command["command_id"],
                                command["device_id"],
                                command["action"],
                                issued_at,
                                expires_at,
                                json.dumps(command, separators=(",", ":")),
                            ),
                        )
                    self._prune_history(event["device_id"])
                    self._db.commit()
            except Exception:
                self._db.rollback()
                raise

        return {
            "duplicate": False,
            "out_of_order": out_of_order,
            "command": command,
        }

    def mark_command_sent(self, command_id: str) -> None:
        with self._lock:
            self._db.execute(
                "UPDATE commands SET status = 'sent' "
                "WHERE command_id = ? AND status = 'created'",
                (command_id,),
            )
            self._db.commit()

    def create_manual_command(
        self, device_id: str, action: str, now: datetime | None = None
    ) -> dict | None:
        if not DEVICE_ID_PATTERN.fullmatch(device_id):
            raise ValueError("invalid device_id")
        if action not in {"watering_on", "watering_off"}:
            raise ValueError("action must be watering_on or watering_off")

        issued = now or utc_now()
        issued_at = utc_text(issued)
        expires_at = utc_text(issued + COMMAND_TTL)
        command = {
            "schema_version": 1,
            "command_id": str(uuid.uuid4()),
            "device_id": device_id,
            "action": action,
            "issued_at": issued_at,
            "expires_at": expires_at,
        }
        with self._lock, self._db:
            device = self._db.execute(
                "SELECT control_mode FROM devices WHERE device_id = ?", (device_id,)
            ).fetchone()
            if device is None:
                return None
            if device["control_mode"] != "manual":
                raise ValueError("device is in automatic mode")
            self._db.execute(
                "UPDATE devices SET watering_state = ?, dry_streak = 0, "
                "updated_at = ? WHERE device_id = ?",
                ("on" if action == "watering_on" else "off", issued_at, device_id),
            )
            self._db.execute(
                """
                INSERT INTO commands(
                    command_id, device_id, action, status,
                    issued_at, expires_at, payload
                ) VALUES (?, ?, ?, 'created', ?, ?, ?)
                """,
                (
                    command["command_id"],
                    device_id,
                    action,
                    issued_at,
                    expires_at,
                    json.dumps(command, separators=(",", ":")),
                ),
            )
            self._prune_history(device_id)
        return command

    def set_control_mode(
        self, device_id: str, mode: str, now: datetime | None = None
    ) -> bool:
        if mode not in {"automatic", "manual"}:
            raise ValueError("mode must be automatic or manual")
        with self._lock, self._db:
            cursor = self._db.execute(
                "UPDATE devices SET control_mode = ?, dry_streak = 0, updated_at = ? "
                "WHERE device_id = ?",
                (mode, utc_text(now), device_id),
            )
        return cursor.rowcount == 1

    def pending_commands(self, now: datetime | None = None) -> list[dict]:
        current = utc_text(now)
        with self._lock:
            rows = self._db.execute(
                """
                SELECT command_id, device_id, payload FROM commands
                WHERE status = 'created' AND expires_at > ?
                ORDER BY rowid
                """,
                (current,),
            ).fetchall()
        return [
            {
                "command_id": row["command_id"],
                "device_id": row["device_id"],
                "payload": row["payload"],
            }
            for row in rows
        ]

    def process_ack(
        self, payload: bytes | str, topic: str, now: datetime | None = None
    ) -> bool:
        ack = validate_ack(payload, topic, now)
        with self._lock:
            row = self._db.execute(
                "SELECT status, expires_at, issued_at, ack_at FROM commands "
                "WHERE command_id = ? AND device_id = ?",
                (ack["command_id"], ack["device_id"]),
            ).fetchone()
            if row is None:
                raise ValueError("ACK does not match a known command")
            if row["status"] == ack["status"]:
                if row["ack_at"] is None:
                    self._db.execute(
                        "UPDATE commands SET ack_at = ? WHERE command_id = ?",
                        (ack["ack_at"], ack["command_id"]),
                    )
                    self._db.commit()
                    return True
                return False
            if row["status"] in {"applied", "expired"}:
                raise ValueError("conflicting ACK for completed command")

            final_status = ack["status"]
            if final_status == "applied":
                ack_at = parse_utc(ack["ack_at"], "ack_at")
                issued_at = parse_utc(row["issued_at"], "issued_at")
                expires_at = parse_utc(row["expires_at"], "expires_at")
                if (
                    ack_at < issued_at - COMMAND_CLOCK_SKEW
                    or ack_at > expires_at + COMMAND_CLOCK_SKEW
                ):
                    logging.warning(
                        "Applied ACK for command %s is outside its allowed clock-skew window",
                        ack["command_id"],
                    )
                    final_status = "unknown"
            if final_status == "unknown":
                logging.warning(
                    "Command %s was not confirmed as applied (device status=%s)",
                    ack["command_id"],
                    ack["status"],
                )
            self._db.execute(
                "UPDATE commands SET status = ?, ack_at = ? WHERE command_id = ?",
                (final_status, ack["ack_at"], ack["command_id"]),
            )
            self._db.commit()
        return True

    def mark_unacknowledged_commands_unknown(self, now: datetime | None = None) -> int:
        current = utc_text(now)
        with self._lock:
            cursor = self._db.execute(
                """
                UPDATE commands SET status = 'unknown'
                WHERE status IN ('created', 'sent') AND expires_at <= ?
                """,
                (current,),
            )
            self._db.commit()
            return cursor.rowcount

    def list_devices(self) -> list[str]:
        with self._lock:
            rows = self._db.execute(
                "SELECT device_id FROM devices ORDER BY device_id"
            ).fetchall()
        return [row["device_id"] for row in rows]

    def latest(self, device_id: str) -> dict | None:
        with self._lock:
            device = self._db.execute(
                "SELECT * FROM devices WHERE device_id = ?", (device_id,)
            ).fetchone()
            if device is None:
                return None
            latest_command = self._db.execute(
                "SELECT command_id, action, status, issued_at, expires_at, ack_at "
                "FROM commands WHERE device_id = ? ORDER BY rowid DESC LIMIT 1",
                (device_id,),
            ).fetchone()
            latest_event = None
            if device["latest_event_id"] is not None:
                latest_event = self._db.execute(
                    "SELECT event_id, device_id, observed_at, received_at, metric, "
                    "value, unit, source FROM events WHERE event_id = ?",
                    (device["latest_event_id"],),
                ).fetchone()
        return {
            "device_id": device["device_id"],
            "watering_state": device["watering_state"],
            "control_mode": device["control_mode"],
            "latest": dict(latest_event) if latest_event else None,
            "last_command": dict(latest_command) if latest_command else None,
        }

    def events(self, device_id: str, limit: int = 30) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                """
                SELECT event_id, device_id, observed_at, received_at,
                       metric, value, unit, source
                FROM events WHERE device_id = ?
                ORDER BY observed_at DESC, rowid DESC LIMIT ?
                """,
                (device_id, limit),
            ).fetchall()
        return [dict(row) for row in reversed(rows)]

    def commands(self, device_id: str, limit: int = 30) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                """
                SELECT command_id, device_id, action, status,
                       issued_at, expires_at, ack_at
                FROM commands WHERE device_id = ?
                ORDER BY rowid DESC LIMIT ?
                """,
                (device_id, limit),
            ).fetchall()
        return [dict(row) for row in rows]


class GreenhouseApplication:
    def __init__(self, store: GreenhouseStore, mqtt_client):
        self.store = store
        self.mqtt = mqtt_client

    def publish_command(
        self, command_id: str, device_id: str, payload: str
    ) -> bool:
        import paho.mqtt.client as mqtt

        topic = f"pzir/course/{device_id}/command"
        info = self.mqtt.publish(topic, payload, qos=1, retain=False)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            logging.error(
                "MQTT publish was not accepted for command %s (status=%s)",
                command_id,
                info.rc,
            )
            return False
        self.store.mark_command_sent(command_id)
        return True

    def issue_command(self, device_id: str, action: str) -> tuple[dict | None, bool]:
        command = self.store.create_manual_command(device_id, action)
        if command is None:
            return None, False
        payload = json.dumps(command, separators=(",", ":"))
        published = self.publish_command(
            command["command_id"], device_id, payload
        )
        return command, published

    def on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            logging.error("MQTT connection failed: %s", reason_code)
            return
        client.subscribe(
            [("pzir/course/+/telemetry", 1), ("pzir/course/+/ack", 1)]
        )
        for pending in self.store.pending_commands():
            self.publish_command(
                pending["command_id"],
                pending["device_id"],
                pending["payload"],
            )

    def on_message(self, client, userdata, message) -> None:
        command = None
        try:
            if TELEMETRY_TOPIC.fullmatch(message.topic):
                result = self.store.process_telemetry(
                    message.payload, message.topic
                )
                if result["duplicate"]:
                    logging.info("Ignored duplicate event on %s", message.topic)
                elif result["out_of_order"]:
                    logging.warning("Stored out-of-order event without applying policy")
                else:
                    logging.info("Accepted telemetry on %s", message.topic)
                command = result["command"]
            elif ACK_TOPIC.fullmatch(message.topic):
                updated = self.store.process_ack(message.payload, message.topic)
                logging.info("Accepted application ACK on %s (updated=%s)",
                             message.topic, updated)
        except ValueError as exc:
            logging.warning("Rejected MQTT message on %s: %s", message.topic, exc)
            return

        if command is not None:
            self.publish_command(
                command["command_id"],
                command["device_id"],
                json.dumps(command, separators=(",", ":")),
            )


class DashboardHandler(BaseHTTPRequestHandler):
    store: GreenhouseStore
    application: GreenhouseApplication

    def _json(self, status: int, value: object) -> None:
        body = json.dumps(value, separators=(",", ":"), allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urlsplit(self.path)
        if parsed.path == "/":
            body = DASHBOARD_HTML
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if parsed.path == "/api/health":
            self._json(200, {"status": "ok"})
            return
        if parsed.path == "/api/devices":
            self._json(200, {"devices": self.store.list_devices()})
            return

        match = re.fullmatch(r"/api/devices/([^/]+)/(latest|events|commands)",
                             parsed.path)
        if match is None:
            self._json(404, {"error": "not found"})
            return

        device_id, resource = match.groups()
        if not DEVICE_ID_PATTERN.fullmatch(device_id):
            self._json(400, {"error": "invalid device_id"})
            return
        if resource == "latest":
            value = self.store.latest(device_id)
            self._json(200 if value is not None else 404,
                       value if value is not None else {"error": "unknown device"})
            return

        query = parse_qs(parsed.query)
        try:
            limit_values = query.get("limit", ["30"])
            if len(limit_values) != 1:
                raise ValueError
            limit = int(limit_values[0])
            if not 1 <= limit <= 100:
                raise ValueError
        except ValueError:
            self._json(400, {"error": "limit must be an integer from 1 to 100"})
            return

        if self.store.latest(device_id) is None:
            self._json(404, {"error": "unknown device"})
        elif resource == "events":
            self._json(200, {"events": self.store.events(device_id, limit)})
        else:
            self._json(200, {"commands": self.store.commands(device_id, limit)})

    def do_POST(self) -> None:
        parsed = urlsplit(self.path)
        match = re.fullmatch(r"/api/devices/([^/]+)/(commands|mode)", parsed.path)
        if match is None:
            self._json(404, {"error": "not found"})
            return

        device_id, resource = match.groups()
        if not DEVICE_ID_PATTERN.fullmatch(device_id):
            self._json(400, {"error": "invalid device_id"})
            return
        try:
            content_length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            self._json(400, {"error": "invalid Content-Length"})
            return
        if content_length <= 0:
            self._json(400, {"error": "request body is required"})
            return
        if content_length > MAX_PAYLOAD_BYTES:
            self._json(413, {"error": "request body is too large"})
            return
        try:
            payload = json.loads(self.rfile.read(content_length).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._json(400, {"error": "request body must be valid JSON"})
            return
        if resource == "mode":
            if (
                not isinstance(payload, dict)
                or set(payload) != {"mode"}
                or not isinstance(payload["mode"], str)
                or payload["mode"] not in {"automatic", "manual"}
            ):
                self._json(400, {"error": "mode must be automatic or manual"})
                return
            if not self.store.set_control_mode(device_id, payload["mode"]):
                self._json(404, {"error": "unknown device"})
                return
            self._json(200, {
                "device_id": device_id,
                "control_mode": payload["mode"],
            })
            return

        if (
            not isinstance(payload, dict)
            or set(payload) != {"action"}
            or not isinstance(payload["action"], str)
            or payload["action"] not in {"watering_on", "watering_off"}
        ):
            self._json(400, {"error": "action must be watering_on or watering_off"})
            return

        try:
            command, published = self.application.issue_command(
                device_id, payload["action"]
            )
        except ValueError as exc:
            self._json(409, {"error": str(exc)})
            return
        if command is None:
            self._json(404, {"error": "unknown device"})
        elif not published:
            self._json(502, {
                "error": "MQTT publish was not accepted",
                "command_id": command["command_id"],
            })
        else:
            self._json(201, {"command": command})

    def log_message(self, fmt: str, *args) -> None:
        logging.info("HTTP %s - %s", self.address_string(), fmt % args)


DASHBOARD_HTML = Path(__file__).with_name("www").joinpath("index.html").read_bytes()


def run() -> None:
    try:
        import paho.mqtt.client as mqtt
    except ImportError as exc:
        raise SystemExit("Install service dependencies: python -m pip install -r requirements.txt") from exc

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=os.environ.get(
        "GREENHOUSE_DB", str(Path(__file__).with_name("greenhouse.sqlite3"))
    ))
    parser.add_argument("--mqtt-host", default=os.environ.get("MQTT_HOST", "127.0.0.1"))
    parser.add_argument("--mqtt-port", type=int, default=int(os.environ.get("MQTT_PORT", "1883")))
    parser.add_argument("--http-host", default=os.environ.get("HTTP_HOST", "127.0.0.1"))
    parser.add_argument("--http-port", type=int, default=int(os.environ.get("HTTP_PORT", "8080")))
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    store = GreenhouseStore(args.db)
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="greenhouse-course-backend",
    )
    application = GreenhouseApplication(store, client)
    client.on_connect = application.on_connect
    client.on_message = application.on_message
    server_class = type("GreenhouseHTTPServer", (ThreadingHTTPServer,), {})
    server_class.daemon_threads = True
    handler_class = type(
        "GreenhouseDashboardHandler",
        (DashboardHandler,),
        {"store": store, "application": application},
    )
    server = server_class((args.http_host, args.http_port), handler_class)
    stop_expiry = threading.Event()
    mqtt_started = False

    def expire_loop() -> None:
        while not stop_expiry.wait(1.0):
            count = store.mark_unacknowledged_commands_unknown()
            if count:
                logging.warning("Marked %d watering command(s) unknown after timeout", count)

    expiry_thread = threading.Thread(target=expire_loop, name="command-expiry", daemon=True)
    try:
        client.connect(args.mqtt_host, args.mqtt_port, keepalive=60)
        client.loop_start()
        mqtt_started = True
        expiry_thread.start()
        logging.info("HTTP dashboard: http://%s:%d", args.http_host, args.http_port)
        logging.info("SQLite database: %s", args.db)
        server.serve_forever()
    except KeyboardInterrupt:
        logging.info("Shutting down")
    finally:
        stop_expiry.set()
        server.server_close()
        if mqtt_started:
            client.disconnect()
            client.loop_stop()
        if expiry_thread.is_alive():
            expiry_thread.join(timeout=2)
        store.close()


if __name__ == "__main__":
    run()
