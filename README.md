# Greenhouse server (variant 2)

This directory contains the MQTT broker, backend, SQLite database volume,
simulator, and tests. Start the stack from this directory:

```sh
docker compose up --build -d
docker compose ps
docker compose logs -f backend
```

The dashboard/API is at `http://localhost:8080/`; MQTT listens on port `1883`.
The backend connects to the broker over the Compose network. Data is persisted
in the `greenhouse-data` Docker volume. Stop the services with
`docker compose down`; add `-v` only when intentionally deleting stored data.

The Mosquitto development broker permits anonymous, unencrypted connections.
Do not expose it to untrusted networks. On the hardware, set
`LOCAL_MQTT_SERVER` in `zephyr_application/include/mqtt.h` to the LAN IP of
the machine running Docker (the current value is `192.168.1.107`).

## Telemetry and policy

The device publishes QoS 1 messages to
`pzir/course/<device_id>/telemetry`:

```json
{
  "schema_version": 1,
  "event_id": "a7b5e9d0-8f61-4e1f-9945-6b2f87fcb335",
  "device_id": "greenhouse-01",
  "observed_at": "2026-09-27T12:00:00Z",
  "metric": "soil_moisture",
  "value": 44,
  "unit": "%",
  "source": "sensor"
}
```

The device ID is `greenhouse-01`. `event_id` is a UUID v4 and is used for
deduplication. `observed_at` is UTC from SNTP. Calibration currently maps raw
ADC 2050 (air) to 0% and 875 (water) to 100%, clamped to 0–100%. Treat that
mapping as provisional until calibrated with dry and watered soil.

The variant-2 policy requests watering after three consecutive readings below
30%; watering is cancelled only above 40%. The backend publishes commands to
`pzir/course/<device_id>/command`, records them in SQLite, validates device
application ACKs on `pzir/course/<device_id>/ack`, and marks unanswered
commands `unknown` after 10 seconds. Event IDs and command IDs make retries
idempotent at the application level. The device LED/software state is only a
safe actuator indicator; it is not a pump controller.

Device and server clocks can differ slightly. The device accounts for the
fractional SNTP timestamp, allows up to five seconds of forward command-time
skew, and the backend applies the same five-second tolerance when checking an
ACK timestamp against its command window.

Telemetry validation checks the schema, metric/unit, range, provenance, topic
and payload device IDs, freshness, and event deduplication. Valid events and
command/ACK state are stored in SQLite. To keep the database bounded, it
retains at most the newest 5,000 events and 100 commands per device. The
dashboard shows the 10 most recent commands above the 10 most recent events;
the API accepts `limit` values up to 100.

## Dashboard and API

* `GET /api/health` — backend health.
* `GET /api/devices` — known devices.
* `GET /api/devices/<id>/latest` — current measurement, provenance, watering
  state, and latest command.
* `GET /api/devices/<id>/events?limit=30` — event history.
* `GET /api/devices/<id>/commands?limit=30` — command/ACK history.

View live broker traffic from the host with Mosquitto client tools:

```sh
mosquitto_sub -h 127.0.0.1 -t 'pzir/course/+/telemetry' -v
mosquitto_sub -h 127.0.0.1 -t 'pzir/course/+/command' -v
mosquitto_sub -h 127.0.0.1 -t 'pzir/course/+/ack' -v
```

## Simulator and tests

Run the deterministic normal/dry/recovery scenario from inside the backend
container. It publishes 30 events as `greenhouse-sim-01`, emulates the device,
and ACKs generated commands:

```sh
docker compose exec backend python simulator.py --mqtt-host mqtt --interval 1.1
```

Run the 15 backend tests in a disposable container:

```sh
docker compose run --rm --no-deps backend python -m unittest discover -s tests -v
```

## Firmware

From the Zephyr workspace root, build and flash the ESP32-C3 SuperMini:

```sh
./venv/bin/west build -b esp32c3_supermini zephyr_application -d build_esp32c3
./venv/bin/west flash -d build_esp32c3 --esp-device /dev/ttyACM0
```

Replace `/dev/ttyACM0` with the board serial port. Configure Wi-Fi using the
Zephyr Wi-Fi shell. For Pico 2W:

```sh
./venv/bin/west build -b rpi_pico2/rp2350a/m33_0/w zephyr_application -d build
```

The service tests exercise schema and boundary validation, deduplication,
out-of-order events, threshold logic, and ACK/timeout behavior. Actual Wi-Fi,
NTP, sensor calibration, and hardware indicator behavior still require a
physical-board demonstration.
