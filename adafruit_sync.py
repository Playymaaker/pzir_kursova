import json
import os
import sys
import urllib.request
import urllib.error

import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "broker.hivemq.com")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
DEVICE_ID = "tank-05"
TOPIC_TELEMETRY = f"pzir/hulchenko-ki404/{DEVICE_ID}/telemetry"
TOPIC_COMMAND = f"pzir/hulchenko-ki404/{DEVICE_ID}/command"
TOPIC_ACK = f"pzir/hulchenko-ki404/{DEVICE_ID}/ack"

AIO_USERNAME = os.getenv("AIO_USERNAME", "")
AIO_KEY = os.getenv("AIO_KEY", "")

last_command_action = {}


def send_to_adafruit(feed_key: str, value) -> None:
    if not AIO_USERNAME or not AIO_KEY:
        print(f"[CLOUD SKIP] Змінні AIO_USERNAME / AIO_KEY не задані (feed={feed_key}, val={value})")
        return

    url = f"https://io.adafruit.com/api/v2/{AIO_USERNAME}/feeds/{feed_key}/data"
    payload = json.dumps({"value": value}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "X-AIO-Key": AIO_KEY,
            "Content-Type": "application/json"
        },
        method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            if resp.status in (200, 201):
                print(f"[ADAFRUIT IO OK] -> {feed_key} = {value}")
    except urllib.error.HTTPError as e:
        print(f"[ADAFRUIT IO ERR] HTTP {e.code} для {feed_key}: {e.read().decode('utf-8', errors='replace')}")
    except Exception as exc:
        print(f"[ADAFRUIT IO ERR] {exc}")


def on_connect(cli, userdata, flags, reason_code, properties):
    print(f"[BRIDGE] Підключено до MQTT {MQTT_HOST}:{MQTT_PORT} (rc={reason_code})")
    cli.subscribe([(TOPIC_TELEMETRY, 1), (TOPIC_COMMAND, 1), (TOPIC_ACK, 1)])


def on_message(cli, userdata, msg):
    raw = msg.payload.decode("utf-8", errors="replace")
    try:
        data = json.loads(raw)
    except Exception:
        return

    if msg.topic == TOPIC_TELEMETRY:
        metric = data.get("metric")
        val = data.get("value")
        if metric == "water_level":
            send_to_adafruit("water-level", val)
        elif metric == "overflow_alarm":
            send_to_adafruit("overflow-alarm", val)

    elif msg.topic == TOPIC_COMMAND:
        cmd_id = data.get("command_id")
        action = data.get("action")
        if cmd_id and action:
            last_command_action[cmd_id] = action
            print(f"[BRIDGE CMD] Зареєстровано команду {cmd_id} ({action})")

    elif msg.topic == TOPIC_ACK:
        cmd_id = data.get("command_id")
        status = data.get("status")
        if status == "applied" and cmd_id in last_command_action:
            action = last_command_action[cmd_id]
            pump_val = 1 if action == "pump_on" else 0
            send_to_adafruit("pump-state", pump_val)


def main():
    if not AIO_USERNAME or not AIO_KEY:
        print("УВАГА: Не задано змінні середовища AIO_USERNAME та AIO_KEY!", file=sys.stderr)
        print("Приклад: $env:AIO_USERNAME='Plaaymaker'; $env:AIO_KEY='твій_ключ'", file=sys.stderr)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pzir-bridge-tank-05")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    print("Хмарний міст Adafruit IO запущено. Натисніть Ctrl+C для зупинки.")
    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("\nЗупинка хмарного мосту...")
        client.disconnect()


if __name__ == "__main__":
    main()
