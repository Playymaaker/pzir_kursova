import json
import os
import tempfile
import unittest
from datetime import datetime, timezone

from water_schema import TankState, ValidationError, advance_tank, validate_telemetry
from mqtt_worker import TankProcessor


class TestTankPolicyAndStorage(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".db")
        self.tmp.close()
        self.proc = TankProcessor(db_path=self.tmp.name, mqtt_client=None)

    def tearDown(self):
        self.proc.conn.close()
        if os.path.exists(self.tmp.name):
            os.remove(self.tmp.name)

    def test_valid_telemetry_accepted(self):
        now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        payload = {
            "schema_version": 1,
            "event_id": "evt-1001",
            "device_id": "tank-05",
            "observed_at": "2026-12-12T11:59:50Z",
            "metric": "water_level",
            "value": 45.5,
            "unit": "%",
            "source": "sensor"
        }
        validate_telemetry(payload, "tank-05", now_utc=now)

    def test_out_of_range_and_stale_rejected(self):
        now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        bad_val = {
            "schema_version": 1, "event_id": "evt-1002", "device_id": "tank-05",
            "observed_at": "2026-12-12T11:59:55Z", "metric": "water_level",
            "value": 105.0, "unit": "%", "source": "sensor"
        }
        with self.assertRaises(ValidationError):
            validate_telemetry(bad_val, "tank-05", now_utc=now)

        stale_ev = {
            "schema_version": 1, "event_id": "evt-1003", "device_id": "tank-05",
            "observed_at": "2026-12-12T11:50:00Z", "metric": "water_level",
            "value": 50.0, "unit": "%", "source": "sensor"
        }
        with self.assertRaises(ValidationError):
            validate_telemetry(stale_ev, "tank-05", now_utc=now)

    def test_two_consecutive_low_starts_pump_and_high_stops(self):
        st = TankState()
        st, act1 = advance_tank(st, "water_level", 18.0)
        self.assertIsNone(act1)
        self.assertFalse(st.pump_on)
        self.assertEqual(st.low_streak, 1)

        # Нормальний вимір скидає лічильник підряд
        st, act_norm = advance_tank(st, "water_level", 25.0)
        self.assertIsNone(act_norm)
        self.assertEqual(st.low_streak, 0)

        # Два низьких виміри підряд запускають насос
        st, _ = advance_tank(st, "water_level", 19.0)
        st, act2 = advance_tank(st, "water_level", 17.5)
        self.assertEqual(act2, "pump_on")
        self.assertTrue(st.pump_on)

        # Досягнення > 80% зупиняє насос
        st, act3 = advance_tank(st, "water_level", 82.0)
        self.assertEqual(act3, "pump_off")
        self.assertFalse(st.pump_on)

    def test_overflow_immediately_stops_pump_and_blocks_start(self):
        st = TankState(pump_on=True, low_streak=0, overflow=False, last_level=50.0)
        st, act = advance_tank(st, "overflow_alarm", 1)
        self.assertEqual(act, "pump_off")
        self.assertFalse(st.pump_on)
        self.assertTrue(st.overflow)

        # Поки активний перелив, низький рівень не може запустити насос
        st, _ = advance_tank(st, "water_level", 10.0)
        st, act_blocked = advance_tank(st, "water_level", 10.0)
        self.assertIsNone(act_blocked)
        self.assertFalse(st.pump_on)

    def test_idempotency_and_command_timeout(self):
        now = datetime.now(timezone.utc)
        ev = json.dumps({
            "schema_version": 1, "event_id": "evt-dup-77", "device_id": "tank-05",
            "observed_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "metric": "water_level",
            "value": 15.0, "unit": "%", "source": "sensor"
        })
        self.proc.handle_telemetry("pzir/hulchenko-ki404/tank-05/telemetry", ev, now_utc=now)
        self.proc.handle_telemetry("pzir/hulchenko-ki404/tank-05/telemetry", ev, now_utc=now)

        count = self.proc.conn.execute("SELECT COUNT(*) FROM events WHERE event_id='evt-dup-77'").fetchone()[0]
        self.assertEqual(count, 1)

        cmd = self.proc.issue_command("pump_on", ttl_seconds=-5)
        expired = self.proc.expire_timed_out_commands()
        self.assertEqual(expired, 1)
        status = self.proc.conn.execute("SELECT status FROM commands WHERE command_id=?", (cmd["command_id"],)).fetchone()[0]
        self.assertEqual(status, "unknown")


if __name__ == "__main__":
    unittest.main()
