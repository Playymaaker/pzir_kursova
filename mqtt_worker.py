import json
import os
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

import paho.mqtt.client as mqtt

from water_schema import TankState, ValidationError, advance_tank, validate_telemetry

MQTT_HOST = os.getenv("MQTT_HOST", "broker.hivemq.com")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
DEVICE_ID = "tank-05"
TOPIC_PREFIX = f"pzir/hulchenko-ki404/{DEVICE_ID}"
TOPIC_TELEMETRY = f"{TOPIC_PREFIX}/telemetry"
TOPIC_COMMAND = f"{TOPIC_PREFIX}/command"
TOPIC_ACK = f"{TOPIC_PREFIX}/ack"
DB_PATH = os.getenv("DB_PATH", "tank.db")


def utc_now_str(offset_seconds: int = 0) -> str:
    dt = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


class TankProcessor:
    def __init__(self, db_path: str = DB_PATH, mqtt_client: Optional[mqtt.Client] = None):
        self.db_path = db_path
        self.mqtt_client = mqtt_client
        self.lock = threading.Lock()
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_db()
        self.state = self._load_state()

    def _init_db(self) -> None:
        with self.conn:
            self.conn.executescript("""
                CREATE TABLE IF NOT EXISTS events (
                    event_id TEXT PRIMARY KEY,
                    device_id TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    metric TEXT NOT NULL,
                    value REAL NOT NULL,
                    unit TEXT NOT NULL,
                    source TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_events_dev_time ON events(device_id, observed_at);

                CREATE TABLE IF NOT EXISTS commands (
                    command_id TEXT PRIMARY KEY,
                    device_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    status TEXT NOT NULL,
                    issued_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    ack_at TEXT
                );

                CREATE TABLE IF NOT EXISTS device_states (
                    device_id TEXT PRIMARY KEY,
                    pump_on INTEGER NOT NULL,
                    low_streak INTEGER NOT NULL,
                    overflow INTEGER NOT NULL,
                    last_level REAL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS rejected_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    received_at TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    raw_payload TEXT NOT NULL,
                    reason TEXT NOT NULL
                );
            """)

    def _load_state(self) -> TankState:
        row = self.conn.execute(
            "SELECT pump_on, low_streak, overflow, last_level FROM device_states WHERE device_id = ?",
            (DEVICE_ID,)
        ).fetchone()
        if row:
            return TankState(
                pump_on=bool(row["pump_on"]),
                low_streak=int(row["low_streak"]),
                overflow=bool(row["overflow"]),
                last_level=row["last_level"]
            )
        state = TankState()
        self._save_state(state)
        return state

    def _save_state(self, state: TankState) -> None:
        self.conn.execute("""
            INSERT INTO device_states (device_id, pump_on, low_streak, overflow, last_level, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(device_id) DO UPDATE SET
                pump_on = excluded.pump_on,
                low_streak = excluded.low_streak,
                overflow = excluded.overflow,
                last_level = excluded.last_level,
                updated_at = excluded.updated_at
        """, (
            DEVICE_ID,
            int(state.pump_on),
            state.low_streak,
            int(state.overflow),
            state.last_level,
            utc_now_str()
        ))

    def _log_rejected(self, topic: str, raw_payload: str, reason: str) -> None:
        print(f"[REJECT] {topic}: {reason}")
        with self.conn:
            self.conn.execute(
                "INSERT INTO rejected_events (received_at, topic, raw_payload, reason) VALUES (?, ?, ?, ?)",
                (utc_now_str(), topic, raw_payload, reason)
            )

    def issue_command(self, action: str, ttl_seconds: int = 10) -> dict:
        cmd_id = f"cmd-{uuid.uuid4().hex[:8]}"
        issued_at = utc_now_str(0)
        expires_at = utc_now_str(ttl_seconds)
        cmd = {
            "command_id": cmd_id,
            "device_id": DEVICE_ID,
            "action": action,
            "issued_at": issued_at,
            "expires_at": expires_at
        }
        with self.conn:
            self.conn.execute("""
                INSERT INTO commands (command_id, device_id, action, status, issued_at, expires_at, ack_at)
                VALUES (?, ?, ?, 'created', ?, ?, NULL)
            """, (cmd_id, DEVICE_ID, action, issued_at, expires_at))

        if self.mqtt_client:
            self.mqtt_client.publish(TOPIC_COMMAND, json.dumps(cmd), qos=1)
            with self.conn:
                self.conn.execute("UPDATE commands SET status = 'sent' WHERE command_id = ?", (cmd_id,))

        print(f"[CMD SENT] {cmd_id} -> {action} (expires {expires_at})")
        return cmd

    def handle_telemetry(self, topic: str, raw_payload: str, now_utc: Optional[datetime] = None) -> Optional[dict]:
        parts = topic.split("/")
        topic_dev = parts[-2] if len(parts) >= 2 else ""

        try:
            payload = json.loads(raw_payload)
        except Exception as exc:
            with self.lock:
                self._log_rejected(topic, raw_payload, f"Некоректний JSON: {exc}")
            return None

        try:
            validate_telemetry(payload, topic_dev, now_utc=now_utc)
        except ValidationError as exc:
            with self.lock:
                self._log_rejected(topic, raw_payload, str(exc))
            return None

        with self.lock:
            received_at = utc_now_str()
            with self.conn:
                cur = self.conn.execute("""
                    INSERT OR IGNORE INTO events
                    (event_id, device_id, observed_at, received_at, metric, value, unit, source)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    payload["event_id"],
                    payload["device_id"],
                    payload["observed_at"],
                    received_at,
                    payload["metric"],
                    float(payload["value"]),
                    payload["unit"],
                    payload["source"]
                ))
                if cur.rowcount == 0:
                    print(f"[DUPLICATE] Подію {payload['event_id']} проігноровано")
                    return None

                new_state, action = advance_tank(self.state, payload["metric"], float(payload["value"]))
                self.state = new_state
                self._save_state(self.state)

            print(
                f"[EVENT] {payload['metric']}={payload['value']}{payload['unit']} | "
                f"pump_on={self.state.pump_on}, low_streak={self.state.low_streak}, overflow={self.state.overflow}"
            )
            if action:
                return self.issue_command(action)
            return None

    def handle_ack(self, raw_payload: str, now_utc: Optional[datetime] = None) -> bool:
        try:
            data = json.loads(raw_payload)
            cmd_id = data["command_id"]
            status = data["status"]
            ack_at = data.get("ack_at", utc_now_str())
        except Exception as exc:
            print(f"[ACK ERR] Некоректний ACK: {exc}")
            return False

        ref_now = (now_utc or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self.lock:
            row = self.conn.execute(
                "SELECT status, expires_at FROM commands WHERE command_id = ?",
                (cmd_id,)
            ).fetchone()
            if not row:
                print(f"[ACK WARN] Невідомий command_id: {cmd_id}")
                return False

            if row["status"] == "unknown" or ref_now > row["expires_at"]:
                with self.conn:
                    self.conn.execute(
                        "UPDATE commands SET status = 'unknown', ack_at = ? WHERE command_id = ?",
                        (ack_at, cmd_id)
                    )
                print(f"[ACK LATE] Підтвердження для {cmd_id} надійшло після тайм-ауту -> unknown")
                return False

            with self.conn:
                self.conn.execute(
                    "UPDATE commands SET status = ?, ack_at = ? WHERE command_id = ?",
                    (status, ack_at, cmd_id)
                )
            print(f"[ACK OK] Команда {cmd_id} підтверджена зі статусом '{status}'")
            return True

    def expire_timed_out_commands(self, now_utc: Optional[datetime] = None) -> int:
        ref_now = (now_utc or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self.lock:
            with self.conn:
                cur = self.conn.execute("""
                    UPDATE commands
                    SET status = 'unknown'
                    WHERE status IN ('created', 'sent') AND expires_at < ?
                """, (ref_now,))
            if cur.rowcount:
                print(f"[TIMEOUT] {cur.rowcount} команд(и) перейшли у стан 'unknown'")
            return cur.rowcount


def main() -> None:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pzir-mqtt_worker-tank-05")
    proc = TankProcessor(DB_PATH, mqtt_client=client)

    def on_connect(cli, userdata, flags, reason_code, properties):
        print(f"[MQTT] Підключено до {MQTT_HOST}:{MQTT_PORT} (rc={reason_code})")
        cli.subscribe([(TOPIC_TELEMETRY, 1), (TOPIC_ACK, 1)])

    def on_message(cli, userdata, msg):
        payload_str = msg.payload.decode("utf-8", errors="replace")
        if msg.topic == TOPIC_TELEMETRY:
            proc.handle_telemetry(msg.topic, payload_str)
        elif msg.topic == TOPIC_ACK:
            proc.handle_ack(payload_str)

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()

    print("Обробник подій Tank-05 запущено. Натисніть Ctrl+C для зупинки.")
    try:
        while True:
            time.sleep(1)
            proc.expire_timed_out_commands()
    except KeyboardInterrupt:
        print("\nЗупинка обробника...")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
