import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "broker.hivemq.com")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
DEVICE_ID = "tank-05"
TOPIC_TELEMETRY = f"pzir/hulchenko-ki404/{DEVICE_ID}/telemetry"
TOPIC_COMMAND = f"pzir/hulchenko-ki404/{DEVICE_ID}/command"


def utc_now_str(offset_seconds: int = 0) -> str:
    dt = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def make_event(metric: str, value, unit: str, source: str = "simulated", event_id: str = None, offset: int = 0) -> dict:
    return {
        "schema_version": 1,
        "event_id": event_id or f"inj-{uuid.uuid4().hex[:8]}",
        "device_id": DEVICE_ID,
        "observed_at": utc_now_str(offset),
        "metric": metric,
        "value": value,
        "unit": unit,
        "source": source
    }


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"pzir-fault_simulator-{uuid.uuid4().hex[:6]}")
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    time.sleep(0.5)

    def send(payload, desc: str, topic: str = TOPIC_TELEMETRY):
        raw = payload if isinstance(payload, str) else json.dumps(payload)
        client.publish(topic, raw, qos=1)
        print(f"[SENT] {desc}: {raw}")
        time.sleep(2.5)

    if mode in ("fill", "all"):
        print("\n--- Сценарій 1: Низький рівень (< 20% двічі підряд) -> pump_on ---")
        send(make_event("overflow_alarm", 0, "state"), "Поплавок у нормі (0)")
        send(make_event("water_level", 15.5, "%"), "Рівень 15.5% (1-й вимір < 20%)")
        send(make_event("water_level", 14.0, "%"), "Рівень 14.0% (2-й вимір < 20% -> запуск насоса)")

    if mode in ("stop", "all"):
        print("\n--- Сценарій 2: Досягнення верхнього порогу (> 80%) -> pump_off ---")
        send(make_event("water_level", 85.0, "%"), "Рівень 85.0% (> 80% -> зупинка насоса)")

    if mode in ("overflow", "all"):
        print("\n--- Сценарій 3: Аварійне спрацювання поплавка -> негайний pump_off ---")
        send(make_event("water_level", 12.0, "%"), "Низький рівень 12% (1)")
        send(make_event("water_level", 11.0, "%"), "Низький рівень 11% (2 -> насос увімкнено)")
        send(make_event("overflow_alarm", 1, "state"), "Аварійний поплавок = 1 -> екстрена зупинка насоса!")
        send(make_event("overflow_alarm", 0, "state"), "Скидання аварії поплавка = 0")

    if mode in ("faults", "all"):
        print("\n--- Сценарій 4: Дублікат event_id та відхилення невалідних даних ---")
        dup_ev = make_event("water_level", 42.0, "%", event_id="dup-test-001")
        send(dup_ev, "Перша відправка dup-test-001")
        send(dup_ev, "Повторна відправка dup-test-001 (має бути відфільтрована)")
        send(make_event("water_level", 150.0, "%"), "Некоректне значення 150% (має бути відхилено)")
        send(make_event("water_level", 30.0, "%", offset=-600), "Застаріла подія -10 хв (має бути відхилено)")

    if mode in ("esp32_checks", "all"):
        print("\n--- Сценарій 5: Перевірка логіки ESP32 (TTL, невідома команда, дедуплікація) ---")
        expired_cmd = {
            "command_id": f"cmd-exp-{uuid.uuid4().hex[:6]}",
            "device_id": DEVICE_ID,
            "action": "pump_on",
            "issued_at": utc_now_str(-45),
            "expires_at": utc_now_str(-30)
        }
        send(expired_cmd, "Прострочена команда TTL (має бути відхилена ESP32)", TOPIC_COMMAND)
        time.sleep(3.5)
        unknown_cmd = {
            "command_id": f"cmd-unk-{uuid.uuid4().hex[:6]}",
            "device_id": DEVICE_ID,
            "action": "invalid_turbo_mode",
            "issued_at": utc_now_str(0),
            "expires_at": utc_now_str(15)
        }
        send(unknown_cmd, "Невідома дія action (має бути відхилена ESP32)", TOPIC_COMMAND)
        time.sleep(3.5)
        dup_cmd = {
            "command_id": f"cmd-dup-{uuid.uuid4().hex[:6]}",
            "device_id": DEVICE_ID,
            "action": "pump_off",
            "issued_at": utc_now_str(0),
            "expires_at": utc_now_str(15)
        }
        send(dup_cmd, "Перша відправка команди для дедуплікації", TOPIC_COMMAND)
        time.sleep(3.5)
        send(dup_cmd, "Дублікат команди command_id (має бути проігнорований ESP32)", TOPIC_COMMAND)

    time.sleep(0.5)
    client.loop_stop()
    client.disconnect()
    print("\nІн'єкцію тестових даних завершено.")


if __name__ == "__main__":
    main()