from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
import json
import sqlite3
import sys
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen
import uuid
from types import ModuleType
from unittest.mock import patch

from greenhouse_service import (
    DashboardHandler,
    GreenhouseApplication,
    GreenhouseStore,
    utc_text,
    validate_ack,
    validate_telemetry,
)


class GreenhouseServiceTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.store = GreenhouseStore(f"{self.temp_dir.name}/test.sqlite3")
        self.now = datetime.now(timezone.utc).replace(microsecond=0)
        self.device_id = "greenhouse-test-01"
        self.topic = f"pzir/course/{self.device_id}/telemetry"
        self.counter = 0

    def tearDown(self):
        self.store.close()
        self.temp_dir.cleanup()

    def make_event(self, value, *, event_id=None, source="sensor", offset=0):
        self.counter += 1
        observed_at = self.now + timedelta(seconds=offset)
        return {
            "schema_version": 1,
            "event_id": event_id or str(uuid.uuid4()),
            "device_id": self.device_id,
            "observed_at": utc_text(observed_at),
            "metric": "soil_moisture",
            "value": value,
            "unit": "%",
            "source": source,
        }

    def ingest(self, event, *, topic=None, now=None):
        return self.store.process_telemetry(
            json.dumps(event),
            topic or self.topic,
            now=now or self.now + timedelta(seconds=10),
        )

    def test_valid_sensor_event_is_stored_with_provenance(self):
        event = self.make_event(52, source="sensor")
        validated = validate_telemetry(
            json.dumps(event), self.topic, self.now + timedelta(minutes=1)
        )
        result = self.ingest(event)

        self.assertEqual(validated["source"], "sensor")
        self.assertFalse(result["duplicate"])
        latest = self.store.latest(self.device_id)
        self.assertEqual(latest["latest"]["value"], 52.0)
        self.assertEqual(latest["latest"]["unit"], "%")

    def test_topic_payload_device_mismatch_is_rejected(self):
        event = self.make_event(50)
        with self.assertRaisesRegex(ValueError, "do not match"):
            validate_telemetry(
                json.dumps(event),
                "pzir/course/another-device/telemetry",
                self.now + timedelta(minutes=1),
            )

    def test_invalid_units_types_and_ranges_are_rejected(self):
        for value in (True, -0.1, 100.1, float("nan")):
            with self.subTest(value=value):
                event = self.make_event(value)
                with self.assertRaises(ValueError):
                    validate_telemetry(
                        json.dumps(event), self.topic, self.now + timedelta(minutes=1)
                    )

        event = self.make_event(25)
        event["unit"] = "raw"
        with self.assertRaisesRegex(ValueError, "metric=soil_moisture"):
            validate_telemetry(
                json.dumps(event), self.topic, self.now + timedelta(minutes=1)
            )

    def test_watering_starts_only_after_three_consecutive_dry_events(self):
        first = self.ingest(self.make_event(29, offset=0))
        second = self.ingest(self.make_event(20, offset=1))
        third = self.ingest(self.make_event(10, offset=2))

        self.assertIsNone(first["command"])
        self.assertIsNone(second["command"])
        self.assertEqual(third["command"]["action"], "watering_on")
        self.assertEqual(self.store.latest(self.device_id)["watering_state"], "on")

    def test_dry_threshold_is_strict_and_non_dry_event_resets_streak(self):
        self.ingest(self.make_event(29, offset=0))
        self.ingest(self.make_event(30, offset=1))
        self.ingest(self.make_event(29, offset=2))
        self.assertIsNone(self.ingest(self.make_event(29, offset=3))["command"])
        result = self.ingest(self.make_event(29, offset=4))
        self.assertEqual(result["command"]["action"], "watering_on")

    def test_watering_cancels_only_above_forty_percent(self):
        self.ingest(self.make_event(20, offset=0))
        self.ingest(self.make_event(20, offset=1))
        self.ingest(self.make_event(20, offset=2))
        self.assertIsNone(self.ingest(self.make_event(40, offset=3))["command"])
        result = self.ingest(self.make_event(41, offset=4))
        self.assertEqual(result["command"]["action"], "watering_off")
        self.assertEqual(self.store.latest(self.device_id)["watering_state"], "off")

    def test_duplicate_event_is_idempotent_and_does_not_repeat_command(self):
        ids = [str(uuid.uuid4()) for _ in range(3)]
        for offset, event_id in enumerate(ids):
            self.ingest(self.make_event(20, event_id=event_id, offset=offset))
        duplicate = self.make_event(20, event_id=ids[-1], offset=2)
        result = self.ingest(duplicate)

        self.assertTrue(result["duplicate"])
        self.assertEqual(len(self.store.events(self.device_id)), 3)
        self.assertEqual(len(self.store.commands(self.device_id)), 1)

    def test_application_ack_updates_command_state_once(self):
        for offset in range(3):
            result = self.ingest(self.make_event(20, offset=offset))
        command = result["command"]
        self.store.mark_command_sent(command["command_id"])
        ack = {
            "schema_version": 1,
            "command_id": command["command_id"],
            "device_id": self.device_id,
            "status": "applied",
            "ack_at": utc_text(self.now + timedelta(seconds=14)),
        }
        ack_topic = f"pzir/course/{self.device_id}/ack"

        self.assertTrue(validate_ack(json.dumps(ack), ack_topic,
                                     self.now + timedelta(minutes=1)))
        self.assertTrue(self.store.process_ack(json.dumps(ack), ack_topic,
                                               self.now + timedelta(minutes=1)))
        self.assertFalse(self.store.process_ack(json.dumps(ack), ack_topic,
                                                self.now + timedelta(minutes=1)))
        self.assertEqual(self.store.latest(self.device_id)["last_command"]["status"],
                         "applied")

    def test_manual_command_is_recorded_and_updates_device_state(self):
        self.ingest(self.make_event(50))
        issued_at = self.now + timedelta(seconds=10)
        self.store.set_control_mode(self.device_id, "manual", now=issued_at)

        command = self.store.create_manual_command(
            self.device_id, "watering_on", now=issued_at
        )

        self.assertEqual(command["action"], "watering_on")
        self.assertEqual(command["issued_at"], utc_text(issued_at))
        self.assertEqual(
            command["expires_at"], utc_text(issued_at + timedelta(seconds=10))
        )
        self.assertEqual(self.store.latest(self.device_id)["watering_state"], "on")
        self.assertEqual(self.store.commands(self.device_id)[0]["status"], "created")
        self.assertEqual(
            self.store.pending_commands(issued_at + timedelta(seconds=1))[0]["command_id"],
            command["command_id"],
        )

    def test_manual_mode_suppresses_automatic_policy_until_reenabled(self):
        self.ingest(self.make_event(50))
        self.assertTrue(self.store.set_control_mode(self.device_id, "manual"))

        for offset in range(3):
            result = self.ingest(self.make_event(20, offset=offset + 1))
            self.assertIsNone(result["command"])
        self.assertEqual(self.store.latest(self.device_id)["watering_state"], "off")

        self.assertTrue(self.store.set_control_mode(self.device_id, "automatic"))
        for offset in range(3, 6):
            result = self.ingest(self.make_event(20, offset=offset))
        self.assertEqual(result["command"]["action"], "watering_on")

    def test_existing_database_defaults_new_control_mode_to_automatic(self):
        database_path = f"{self.temp_dir.name}/legacy.sqlite3"
        legacy_db = sqlite3.connect(database_path)
        legacy_db.execute(
            """
            CREATE TABLE devices (
                device_id TEXT PRIMARY KEY,
                watering_state TEXT NOT NULL DEFAULT 'off',
                dry_streak INTEGER NOT NULL DEFAULT 0,
                latest_event_id TEXT,
                latest_observed_at TEXT,
                latest_value REAL,
                latest_unit TEXT,
                latest_source TEXT,
                updated_at TEXT NOT NULL
            )
            """
        )
        legacy_db.execute(
            "INSERT INTO devices(device_id, updated_at) VALUES (?, ?)",
            (self.device_id, utc_text(self.now)),
        )
        legacy_db.commit()
        legacy_db.close()

        self.store = GreenhouseStore(database_path)
        self.assertEqual(
            self.store.latest(self.device_id)["control_mode"], "automatic"
        )

    def test_command_publish_uses_qos_2(self):
        from types import SimpleNamespace

        self.ingest(self.make_event(50))
        self.store.set_control_mode(self.device_id, "manual")
        command = self.store.create_manual_command(
            self.device_id, "watering_on"
        )
        publishes = []

        class FakeMqttClient:
            def publish(self, topic, payload, qos, retain):
                publishes.append((topic, json.loads(payload), qos, retain))
                return SimpleNamespace(rc=0)

        application = GreenhouseApplication(self.store, FakeMqttClient())
        paho_module = ModuleType("paho")
        paho_mqtt_module = ModuleType("paho.mqtt")
        paho_client_module = ModuleType("paho.mqtt.client")
        paho_client_module.MQTT_ERR_SUCCESS = 0
        paho_module.mqtt = paho_mqtt_module
        paho_mqtt_module.client = paho_client_module
        with patch.dict(sys.modules, {
            "paho": paho_module,
            "paho.mqtt": paho_mqtt_module,
            "paho.mqtt.client": paho_client_module,
        }):
            self.assertTrue(application.publish_command(
                command["command_id"],
                self.device_id,
                json.dumps(command, separators=(",", ":")),
            ))

        self.assertEqual(
            publishes,
            [(
                f"pzir/course/{self.device_id}/command",
                command,
                2,
                False,
            )],
        )
        self.assertEqual(self.store.commands(self.device_id)[0]["status"], "sent")

    def test_manual_command_rejects_invalid_action_and_unknown_device(self):
        with self.assertRaisesRegex(ValueError, "action must be"):
            self.store.create_manual_command(self.device_id, "water")
        self.assertIsNone(
            self.store.create_manual_command("unknown-device", "watering_on")
        )

    def test_retains_only_the_latest_100_measurements_per_device(self):
        event_ids = []
        for offset in range(101):
            event = self.make_event(50, offset=offset)
            event_ids.append(event["event_id"])
            self.ingest(event)

        events = self.store.events(self.device_id, limit=100)
        self.assertEqual(len(events), 100)
        self.assertEqual(events[0]["event_id"], event_ids[1])
        self.assertEqual(events[-1]["event_id"], event_ids[-1])

    def test_startup_trims_older_measurements_from_existing_database(self):
        event_ids = []
        with patch("greenhouse_service.MAX_EVENTS_PER_DEVICE", 150):
            for offset in range(101):
                event = self.make_event(50, offset=offset)
                event_ids.append(event["event_id"])
                self.ingest(event)

        database_path = self.store.path
        self.store.close()
        self.store = GreenhouseStore(database_path)

        events = self.store.events(self.device_id, limit=100)
        self.assertEqual(len(events), 100)
        self.assertEqual(events[0]["event_id"], event_ids[1])
        self.assertEqual(events[-1]["event_id"], event_ids[-1])

    def test_dashboard_posts_command_to_selected_device(self):
        self.ingest(self.make_event(50))
        published = []
        application = GreenhouseApplication(self.store, mqtt_client=None)
        handler = type(
            "TestDashboardHandler",
            (DashboardHandler,),
            {"store": self.store, "application": application},
        )
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            with patch.object(
                application,
                "publish_command",
                side_effect=lambda command_id, device_id, payload: (
                    published.append((command_id, device_id, json.loads(payload)))
                    or self.store.mark_command_sent(command_id)
                    or True
                ),
            ):
                mode_request = Request(
                    f"http://127.0.0.1:{server.server_port}"
                    f"/api/devices/{self.device_id}/mode",
                    data=json.dumps({"mode": "manual"}).encode(),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(mode_request) as mode_response:
                    mode_result = json.loads(mode_response.read())

                request = Request(
                    f"http://127.0.0.1:{server.server_port}"
                    f"/api/devices/{self.device_id}/commands",
                    data=json.dumps({"action": "watering_on"}).encode(),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(request) as response:
                    result = json.loads(response.read())

            self.assertEqual(mode_response.status, 200)
            self.assertEqual(mode_result["control_mode"], "manual")
            self.assertEqual(response.status, 201)
            self.assertEqual(published[0][1], self.device_id)
            self.assertEqual(published[0][2]["action"], "watering_on")
            self.assertEqual(
                self.store.commands(self.device_id)[0]["status"], "sent"
            )
            self.assertEqual(result["command"]["device_id"], self.device_id)
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_mqtt_callback_publishes_generated_command(self):
        from types import SimpleNamespace

        application = GreenhouseApplication(self.store, mqtt_client=None)
        published = []
        with patch.object(
            application,
            "publish_command",
            side_effect=lambda command_id, device_id, payload: (
                published.append((command_id, device_id, json.loads(payload))) or True
            ),
        ):
            for offset in range(3):
                message = SimpleNamespace(
                    topic=self.topic,
                    payload=json.dumps(
                        self.make_event(20, offset=offset)
                    ).encode(),
                )
                application.on_message(None, None, message)

        self.assertEqual(len(published), 1)
        self.assertEqual(published[0][1], self.device_id)
        self.assertEqual(published[0][2]["action"], "watering_on")

    def test_application_ack_accepts_one_second_device_clock_skew(self):
        for offset in range(3):
            result = self.ingest(self.make_event(20, offset=offset))
        command = result["command"]
        ack = {
            "schema_version": 1,
            "command_id": command["command_id"],
            "device_id": self.device_id,
            "status": "applied",
            "ack_at": utc_text(self.now + timedelta(seconds=9)),
        }
        ack_topic = f"pzir/course/{self.device_id}/ack"

        self.assertTrue(
            self.store.process_ack(
                json.dumps(ack), ack_topic, self.now + timedelta(minutes=1)
            )
        )
        self.assertEqual(self.store.latest(self.device_id)["last_command"]["status"],
                         "applied")

    def test_application_ack_outside_clock_skew_is_not_marked_applied(self):
        for offset in range(3):
            result = self.ingest(self.make_event(20, offset=offset))
        command = result["command"]
        ack = {
            "schema_version": 1,
            "command_id": command["command_id"],
            "device_id": self.device_id,
            "status": "applied",
            "ack_at": utc_text(self.now + timedelta(seconds=3)),
        }
        ack_topic = f"pzir/course/{self.device_id}/ack"

        self.store.process_ack(json.dumps(ack), ack_topic,
                               self.now + timedelta(minutes=1))
        self.assertEqual(self.store.latest(self.device_id)["last_command"]["status"],
                         "unknown")

    def test_device_unknown_ack_is_recorded_after_server_timeout(self):
        for offset in range(3):
            result = self.ingest(self.make_event(20, offset=offset))
        command = result["command"]
        self.store.mark_unacknowledged_commands_unknown(
            self.now + timedelta(seconds=25)
        )
        ack = {
            "schema_version": 1,
            "command_id": command["command_id"],
            "device_id": self.device_id,
            "status": "unknown",
            "ack_at": utc_text(self.now + timedelta(seconds=11)),
        }
        ack_topic = f"pzir/course/{self.device_id}/ack"

        self.assertTrue(
            self.store.process_ack(
                json.dumps(ack), ack_topic, self.now + timedelta(minutes=1)
            )
        )
        last_command = self.store.latest(self.device_id)["last_command"]
        self.assertEqual(last_command["status"], "unknown")
        self.assertEqual(last_command["ack_at"], ack["ack_at"])

    def test_equal_second_events_and_commands_keep_newest_insertion(self):
        with patch("greenhouse_service.MAX_EVENTS_PER_DEVICE", 5), patch(
            "greenhouse_service.MAX_COMMANDS_PER_DEVICE", 1
        ):
            for value, offset in ((20, 0), (20, 1), (20, 2), (41, 3)):
                self.ingest(self.make_event(value, offset=offset))

            latest = self.store.latest(self.device_id)
            self.assertEqual(latest["last_command"]["action"], "watering_off")
            self.assertEqual(
                [command["action"] for command in self.store.commands(self.device_id)],
                ["watering_off"],
            )

            for _ in range(4):
                last_event = self.make_event(50, offset=3)
                self.ingest(last_event)

            events = self.store.events(self.device_id)
            self.assertEqual(len(events), 5)
            self.assertEqual(events[-1]["event_id"], last_event["event_id"])

    def test_expired_command_without_ack_becomes_unknown(self):
        for offset in range(3):
            result = self.ingest(self.make_event(10, offset=offset))
        command = result["command"]

        changed = self.store.mark_unacknowledged_commands_unknown(
            self.now + timedelta(seconds=25)
        )
        self.assertEqual(changed, 1)
        self.assertEqual(self.store.commands(self.device_id)[0]["status"], "unknown")
        self.assertTrue(self.store.pending_commands(self.now + timedelta(seconds=25)) == [])

    def test_old_and_future_events_are_rejected(self):
        stale = self.make_event(50, offset=-700)
        with self.assertRaisesRegex(ValueError, "stale"):
            validate_telemetry(json.dumps(stale), self.topic, self.now)

        future = self.make_event(50, offset=600)
        with self.assertRaisesRegex(ValueError, "future"):
            validate_telemetry(json.dumps(future), self.topic, self.now)

    def test_out_of_order_event_is_stored_without_rewinding_state(self):
        newer = self.make_event(50, offset=2)
        older = self.make_event(20, offset=1)
        self.ingest(newer)
        result = self.ingest(older)

        self.assertTrue(result["out_of_order"])
        self.assertEqual(self.store.latest(self.device_id)["latest"]["event_id"],
                         newer["event_id"])


if __name__ == "__main__":
    unittest.main()
