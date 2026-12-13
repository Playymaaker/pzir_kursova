import json
import os
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "broker.hivemq.com")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
HTTP_PORT = int(os.getenv("HTTP_PORT", "8090"))
DB_PATH = os.getenv("DB_PATH", "tank.db")
DEVICE_ID = "tank-05"
TOPIC_COMMAND = f"pzir/hulchenko-ki404/{DEVICE_ID}/command"

mqtt_pub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pzir-web_dashboard-tank-05")
mqtt_pub.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
mqtt_pub.loop_start()


def utc_now_str(offset_seconds: int = 0) -> str:
    dt = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def send_manual_command(action: str) -> dict:
    cmd_id = f"cmd-{uuid.uuid4().hex[:8]}"
    issued_at = utc_now_str(0)
    expires_at = utc_now_str(10)
    cmd = {
        "command_id": cmd_id,
        "device_id": DEVICE_ID,
        "action": action,
        "issued_at": issued_at,
        "expires_at": expires_at
    }
    conn = get_db()
    with conn:
        conn.execute("""
            INSERT INTO commands (command_id, device_id, action, status, issued_at, expires_at, ack_at)
            VALUES (?, ?, ?, 'sent', ?, ?, NULL)
        """, (cmd_id, DEVICE_ID, action, issued_at, expires_at))
    conn.close()

    mqtt_pub.publish(TOPIC_COMMAND, json.dumps(cmd), qos=1)
    return cmd


HTML_PAGE = """<!DOCTYPE html>
<html lang="uk">
<head>
  <meta charset="UTF-8">
  <title>SCADA-панель керування резервуаром | Варіант 5</title>
  <style>
    :root {
      --bg: #0b1120;
      --panel: #131c31;
      --border: #23314d;
      --text: #e2e8f0;
      --muted: #94a3b8;
      --accent: #38bdf8;
      --ok: #10b981;
      --danger: #ef4444;
      --warn: #f59e0b;
    }
    * { box-sizing: border-box; }
    body {
      font-family: 'Segoe UI', system-ui, sans-serif;
      background: var(--bg);
      color: var(--text);
      margin: 0;
      padding: 20px 28px;
    }
    header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      border-bottom: 1px solid var(--border);
      padding-bottom: 14px;
      margin-bottom: 22px;
    }
    header h1 { margin: 0; font-size: 21px; letter-spacing: 0.3px; color: #f8fafc; }
    .meta-pill {
      background: #1e293b;
      border: 1px solid var(--border);
      padding: 6px 12px;
      border-radius: 8px;
      font-size: 13px;
      color: var(--accent);
      font-family: monospace;
    }
    .layout {
      display: grid;
      grid-template-columns: 340px 1fr;
      gap: 22px;
      align-items: start;
    }
    .panel {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 20px;
    }
    .panel-title {
      font-size: 12px;
      text-transform: uppercase;
      letter-spacing: 1px;
      color: var(--muted);
      margin-bottom: 16px;
      font-weight: 700;
    }
    .tank-wrap {
      display: flex;
      align-items: center;
      gap: 20px;
      margin-bottom: 20px;
    }
    .tank-box {
      position: relative;
      width: 110px;
      height: 210px;
      border: 3px solid #475569;
      border-top: none;
      border-radius: 0 0 14px 14px;
      background: #090e1a;
      overflow: hidden;
    }
    .water-fill {
      position: absolute;
      bottom: 0;
      left: 0;
      width: 100%;
      height: 0%;
      background: linear-gradient(180deg, #38bdf8 0%, #0284c7 100%);
      transition: height 0.6s ease;
      opacity: 0.85;
    }
    .threshold-line {
      position: absolute;
      left: 0;
      width: 100%;
      border-top: 1px dashed rgba(248, 250, 252, 0.55);
      font-size: 10px;
      color: #cbd5e1;
      padding-left: 4px;
      z-index: 2;
    }
    .t-80 { bottom: 80%; }
    .t-20 { bottom: 20%; }
    .tank-metrics { flex: 1; }
    .level-big { font-size: 38px; font-weight: 800; color: #f8fafc; line-height: 1.1; }
    .status-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 10px 12px;
      background: #0f172a;
      border: 1px solid var(--border);
      border-radius: 10px;
      margin-bottom: 10px;
      font-size: 13px;
    }
    .tag {
      padding: 3px 9px;
      border-radius: 6px;
      font-weight: 700;
      font-size: 12px;
    }
    .tag-ok { background: rgba(16, 185, 129, 0.18); color: #34d399; border: 1px solid rgba(16, 185, 129, 0.4); }
    .tag-danger { background: rgba(239, 68, 68, 0.2); color: #f87171; border: 1px solid rgba(239, 68, 68, 0.45); }
    .tag-on { background: rgba(56, 189, 248, 0.2); color: #38bdf8; border: 1px solid rgba(56, 189, 248, 0.45); }
    .tag-off { background: rgba(148, 163, 184, 0.15); color: #94a3b8; border: 1px solid rgba(148, 163, 184, 0.3); }
    .tag-warn { background: rgba(245, 158, 11, 0.2); color: #fbbf24; border: 1px solid rgba(245, 158, 11, 0.4); }
    .controls { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin-top: 14px; }
    button {
      padding: 10px 12px;
      border-radius: 9px;
      border: none;
      font-weight: 700;
      font-size: 13px;
      cursor: pointer;
      transition: opacity 0.2s;
    }
    button:hover { opacity: 0.88; }
    .btn-start { background: #0284c7; color: #fff; }
    .btn-stop { background: #334155; color: #e2e8f0; border: 1px solid #475569; }
    .cmd-banner {
      background: #0f172a;
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 12px 16px;
      margin-bottom: 18px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: 13px;
    }
    table { width: 100%; border-collapse: collapse; }
    th, td { padding: 9px 11px; text-align: left; border-bottom: 1px solid var(--border); font-size: 13px; }
    th { color: var(--muted); font-weight: 600; font-size: 11px; text-transform: uppercase; background: #0f172a; }
    tr:hover td { background: rgba(56, 189, 248, 0.04); }
    code { color: #7dd3fc; font-family: Consolas, monospace; }
  </style>
</head>
<body>
<header>
  <div>
    <h1>АСУ Резервуар води • Моніторинг та керування насосом</h1>
    <div style="font-size:13px; color:var(--muted); margin-top:3px;">
      Алгоритм гістерезису: &lt; 20% (2 виміри) → запуск | &gt; 80% або поплавок = 1 → зупинка
    </div>
  </div>
  <div class="meta-pill">NODE: tank-05 | MQTT + SQLite</div>
</header>

<div class="layout">
  <div class="panel">
    <div class="panel-title">Мнемосхема резервуара</div>
    <div class="tank-wrap">
      <div class="tank-box">
        <div class="threshold-line t-80">MAX 80%</div>
        <div class="threshold-line t-20">MIN 20%</div>
        <div class="water-fill" id="waterFill"></div>
      </div>
      <div class="tank-metrics">
        <div style="font-size:12px; color:var(--muted); margin-bottom:4px;">Поточний рівень</div>
        <div class="level-big" id="levelVal">— %</div>
        <div style="font-size:12px; color:var(--muted); margin-top:10px;">Діапазон: 0 – 100%</div>
      </div>
    </div>

    <div class="status-row">
      <span>Аварійний поплавок:</span>
      <span id="overflowBadge"><span class="tag tag-off">Очікування</span></span>
    </div>
    <div class="status-row">
      <span>Насос поповнення:</span>
      <span id="pumpState"><span class="tag tag-off">Вимкнено</span></span>
    </div>

    <div class="panel-title" style="margin-top:18px; margin-bottom:8px;">Ручне керування оператором</div>
    <div class="controls">
      <button class="btn-start" onclick="sendCmd('pump_on')">▶ Запустити насос</button>
      <button class="btn-stop" onclick="sendCmd('pump_off')">■ Зупинити насос</button>
    </div>
  </div>

  <div class="panel">
    <div class="panel-title">Контроль команд (ACK / TTL) та журнал телеметрії</div>
    <div class="cmd-banner" id="lastCmd">
      <span>Остання команда керування: <b>відсутня</b></span>
      <span class="tag tag-off">IDLE</span>
    </div>

    <table>
      <thead>
        <tr>
          <th>Час виміру (UTC)</th>
          <th>Прийом (UTC)</th>
          <th>Параметр</th>
          <th>Значення</th>
          <th>Джерело</th>
          <th>Event ID</th>
        </tr>
      </thead>
      <tbody id="eventsBody"></tbody>
    </table>
  </div>
</div>

<script>
async function sendCmd(action) {
  await fetch('/command', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ action })
  });
  refresh();
}

async function refresh() {
  const res = await fetch('/latest');
  const data = await res.json();
  const st = data.state || {};
  const lvl = (st.last_level !== null && st.last_level !== undefined) ? Number(st.last_level) : null;
  document.getElementById('levelVal').textContent = lvl !== null ? `${lvl.toFixed(1)} %` : '— %';
  document.getElementById('waterFill').style.height = lvl !== null ? `${Math.max(0, Math.min(100, lvl))}%` : '0%';

  document.getElementById('overflowBadge').innerHTML = st.overflow
    ? '<span class="tag tag-danger">АВАРІЯ ПЕРЕЛИВУ (1)</span>'
    : '<span class="tag tag-ok">НОРМА (0)</span>';

  document.getElementById('pumpState').innerHTML = st.pump_on
    ? '<span class="tag tag-on">УВІМКНЕНО (ON)</span>'
    : '<span class="tag tag-off">ВИМКНЕНО (OFF)</span>';

  if (data.last_command) {
    const c = data.last_command;
    const cls = c.status === 'applied' ? 'tag-ok' : (c.status === 'unknown' ? 'tag-warn' : 'tag-on');
    document.getElementById('lastCmd').innerHTML = `
      <div>Команда: <code>${c.action}</code> &nbsp;|&nbsp; ID: <code>${c.command_id}</code> &nbsp;|&nbsp; ACK: <b>${c.ack_at || 'очікування...'}</b></div>
      <span class="tag ${cls}">${c.status.toUpperCase()}</span>
    `;
  }

  const evRes = await fetch('/events?limit=15');
  const evData = await evRes.json();
  const tbody = document.getElementById('eventsBody');
  tbody.innerHTML = evData.events.map(e => `
    <tr>
      <td>${e.observed_at}</td>
      <td>${e.received_at}</td>
      <td><code>${e.metric}</code></td>
      <td><b>${e.value}</b> ${e.unit}</td>
      <td><span class="tag ${e.source === 'sensor' ? 'tag-ok' : 'tag-on'}">${e.source}</span></td>
      <td><code>${e.event_id}</code></td>
    </tr>
  `).join('');
}
refresh();
setInterval(refresh, 2000);
</script>
</body>
</html>
"""


class RequestHandler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, data: dict):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/":
            body = HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/latest":
            conn = get_db()
            st = conn.execute("SELECT * FROM device_states WHERE device_id = ?", (DEVICE_ID,)).fetchone()
            cmd = conn.execute("SELECT * FROM commands WHERE device_id = ? ORDER BY rowid DESC LIMIT 1", (DEVICE_ID,)).fetchone()
            ev = conn.execute("SELECT * FROM events WHERE device_id = ? ORDER BY rowid DESC LIMIT 1", (DEVICE_ID,)).fetchone()
            conn.close()
            self._send_json(200, {
                "device_id": DEVICE_ID,
                "state": dict(st) if st else None,
                "last_event": dict(ev) if ev else None,
                "last_command": dict(cmd) if cmd else None
            })
            return

        if parsed.path == "/events":
            qs = parse_qs(parsed.query)
            try:
                limit = int(qs.get("limit", ["30"])[0])
                if not (1 <= limit <= 100):
                    raise ValueError()
            except ValueError:
                self._send_json(400, {"error": "limit має бути від 1 до 100"})
                return

            conn = get_db()
            rows = conn.execute(
                "SELECT * FROM events WHERE device_id = ? ORDER BY rowid DESC LIMIT ?",
                (DEVICE_ID, limit)
            ).fetchall()
            conn.close()
            self._send_json(200, {"device_id": DEVICE_ID, "events": [dict(r) for r in rows]})
            return

        self._send_json(404, {"error": "Маршрут не знайдено"})

    def do_POST(self):
        if self.path == "/command":
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8", errors="replace")
            try:
                data = json.loads(raw)
                action = data.get("action")
                if action not in ("pump_on", "pump_off"):
                    self._send_json(400, {"error": "Невідома дія"})
                    return
                cmd = send_manual_command(action)
                self._send_json(200, {"status": "sent", "command": cmd})
            except Exception as exc:
                self._send_json(400, {"error": str(exc)})
            return

        self._send_json(404, {"error": "Маршрут не знайдено"})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("127.0.0.1", HTTP_PORT), RequestHandler)
    print(f"HTTP REST web_dashboard та вебпанель запущено: http://127.0.0.1:{HTTP_PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nЗупинка вебсервера...")