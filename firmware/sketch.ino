#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <time.h>

const char* WIFI_SSID = "Wokwi-GUEST";
const char* WIFI_PASS = "";
const char* MQTT_BROKER = "broker.hivemq.com";
const int MQTT_PORT = 1883;

const char* DEVICE_ID = "tank-05";
const char* TOPIC_TELEMETRY = "pzir/hulchenko-ki404/tank-05/telemetry";
const char* TOPIC_COMMAND   = "pzir/hulchenko-ki404/tank-05/command";
const char* TOPIC_ACK       = "pzir/hulchenko-ki404/tank-05/ack";

// Піни підключення
const int TRIG_PIN = 5;
const int ECHO_PIN = 18;
const int FLOAT_PIN = 19; // 0 = норма, 1 = аварійний перелив
const int PUMP_LED_PIN = 2; // Індикатор роботи насоса поповнення

const float TANK_HEIGHT_CM = 100.0; // Висота ємності 100 см
const unsigned long TELEMETRY_INTERVAL_MS = 3000;

WiFiClient espClient;
PubSubClient mqtt(espClient);

unsigned long lastTelemetryTime = 0;
unsigned long eventCounter = 0;
int lastOverflowState = -1;
String lastExecutedCmdId = "";

String getUtcTimestamp() {
  struct tm timeinfo;
  if (!getLocalTime(&timeinfo, 100)) {
    return "2026-12-11T12:00:00Z";
  }
  char buf[25];
  strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &timeinfo);
  return String(buf);
}

time_t parseIsoUtcToEpoch(const String& iso) {
  if (iso.length() < 20 || !iso.endsWith("Z")) return 0;
  struct tm t = {0};
  t.tm_year = iso.substring(0, 4).toInt() - 1900;
  t.tm_mon  = iso.substring(5, 7).toInt() - 1;
  t.tm_mday = iso.substring(8, 10).toInt();
  t.tm_hour = iso.substring(11, 13).toInt();
  t.tm_min  = iso.substring(14, 16).toInt();
  t.tm_sec  = iso.substring(17, 19).toInt();
  return mktime(&t);
}

void sendAck(const String& commandId, const String& status) {
  StaticJsonDocument<256> doc;
  doc["command_id"] = commandId;
  doc["device_id"]  = DEVICE_ID;
  doc["status"]     = status;
  doc["ack_at"]     = getUtcTimestamp();

  char buffer[256];
  serializeJson(doc, buffer);
  mqtt.publish(TOPIC_ACK, buffer);
  Serial.print("[ACK SENT] ");
  Serial.println(buffer);
}

void publishMetric(const char* metric, float value, const char* unit, bool isInt) {
  eventCounter++;
  StaticJsonDocument<320> doc;
  doc["schema_version"] = 1;
  doc["event_id"]       = "esp32-" + String(millis()) + "-" + String(eventCounter);
  doc["device_id"]      = DEVICE_ID;
  doc["observed_at"]    = getUtcTimestamp();
  doc["metric"]         = metric;
  if (isInt) {
    doc["value"] = (int)value;
  } else {
    doc["value"] = round(value * 10.0) / 10.0;
  }
  doc["unit"]   = unit;
  doc["source"] = "sensor";

  char buffer[320];
  serializeJson(doc, buffer);
  mqtt.publish(TOPIC_TELEMETRY, buffer);
  Serial.print("[TELEMETRY] ");
  Serial.println(buffer);
}

float measureWaterLevelPercent() {
  digitalWrite(TRIG_PIN, LOW);
  delayMicroseconds(2);
  digitalWrite(TRIG_PIN, HIGH);
  delayMicroseconds(10);
  digitalWrite(TRIG_PIN, LOW);

  long duration = pulseIn(ECHO_PIN, HIGH, 30000);
  float distanceCm = duration * 0.0343 / 2.0;

  if (distanceCm < 0) distanceCm = 0;
  if (distanceCm > TANK_HEIGHT_CM) distanceCm = TANK_HEIGHT_CM;

  float levelPercent = ((TANK_HEIGHT_CM - distanceCm) / TANK_HEIGHT_CM) * 100.0;
  return levelPercent;
}

void mqttCallback(char* topic, byte* payload, unsigned int length) {
  StaticJsonDocument<384> doc;
  DeserializationError err = deserializeJson(doc, payload, length);
  if (err) {
    Serial.println("[ERR] Некоректний JSON команди");
    return;
  }

  String cmdId     = doc["command_id"] | "";
  String devId     = doc["device_id"]  | "";
  String action    = doc["action"]     | "";
  String issuedAt  = doc["issued_at"]  | "";
  String expiresAt = doc["expires_at"] | "";

  if (cmdId == "" || devId == "" || action == "" || issuedAt == "" || expiresAt == "") {
    Serial.println("[REJECT] Відсутні обов'язкові поля команди");
    return;
  }

  if (devId != DEVICE_ID) {
    Serial.println("[REJECT] Невідповідність device_id: " + devId);
    return;
  }

  time_t issEpoch = parseIsoUtcToEpoch(issuedAt);
  time_t expEpoch = parseIsoUtcToEpoch(expiresAt);
  if (issEpoch == 0 || expEpoch == 0 || expEpoch < issEpoch) {
    Serial.println("[REJECT] Некоректні часові мітки команди");
    sendAck(cmdId, "rejected");
    return;
  }

  time_t nowEpoch = time(nullptr);
  if (nowEpoch > 1700000000 && nowEpoch > expEpoch) {
    Serial.println("[REJECT] Команда прострочена (TTL вичерпано)");
    sendAck(cmdId, "expired");
    return;
  }

  if (cmdId == lastExecutedCmdId) {
    Serial.println("[DEDUP] Повторна команда " + cmdId + ", повертаємо applied");
    sendAck(cmdId, "applied");
    return;
  }

  if (action == "pump_on") {
    digitalWrite(PUMP_LED_PIN, HIGH);
    Serial.println("[ACTION] Насос поповнення УВІМКНЕНО (LED ON)");
  } else if (action == "pump_off") {
    digitalWrite(PUMP_LED_PIN, LOW);
    Serial.println("[ACTION] Насос поповнення ВИМКНЕНО (LED OFF)");
  } else {
    Serial.println("[REJECT] Невідома дія: " + action);
    sendAck(cmdId, "rejected");
    return;
  }

  lastExecutedCmdId = cmdId;
  sendAck(cmdId, "applied");
}

void setup() {
  Serial.begin(115200);
  pinMode(TRIG_PIN, OUTPUT);
  pinMode(ECHO_PIN, INPUT);
  pinMode(FLOAT_PIN, INPUT_PULLUP);
  pinMode(PUMP_LED_PIN, OUTPUT);
  digitalWrite(PUMP_LED_PIN, LOW);

  WiFi.begin(WIFI_SSID, WIFI_PASS);
  Serial.print("Підключення до Wi-Fi");
  while (WiFi.status() != WL_CONNECTED) {
    delay(250);
    Serial.print(".");
  }
  Serial.println("\nWi-Fi підключено!");

  setenv("TZ", "UTC0", 1);
  tzset();
  configTime(0, 0, "pool.ntp.org");
  Serial.print("Синхронізація часу NTP");
  struct tm timeinfo;
  while (!getLocalTime(&timeinfo, 500)) {
    Serial.print(".");
  }
  Serial.println("\nЧас NTP синхронізовано!");

  mqtt.setServer(MQTT_BROKER, MQTT_PORT);
  mqtt.setCallback(mqttCallback);
}

void loop() {
  if (time(nullptr) < 1700000000) return;

  if (!mqtt.connected()) {
    String cid = "esp32-tank-05-" + String(random(1000, 9999));
    if (mqtt.connect(cid.c_str())) {
      mqtt.subscribe(TOPIC_COMMAND, 1);
      Serial.println("MQTT підключено! Топік: " + String(TOPIC_TELEMETRY));
    } else {
      delay(1000);
      return;
    }
  }
  mqtt.loop();

  // Миттєва реакція на зміну стану аварійного поплавкового датчика
  int currentOverflow = digitalRead(FLOAT_PIN); // 0 = зачинено/норма, 1 = розімкнено/перелив
  if (currentOverflow != lastOverflowState) {
    lastOverflowState = currentOverflow;
    publishMetric("overflow_alarm", currentOverflow, "state", true);
  }

  // Періодичне вимірювання рівня води (кожні 3 секунди)
  if (millis() - lastTelemetryTime >= TELEMETRY_INTERVAL_MS) {
    lastTelemetryTime = millis();
    float waterLevel = measureWaterLevelPercent();
    publishMetric("water_level", waterLevel, "%", false);
  }
}