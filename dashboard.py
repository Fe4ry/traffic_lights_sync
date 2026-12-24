import json
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


CH_URL = "http://localhost:8123/"
CH_AUTH = ("default", "traffic_pass")


def clickhouse_query(query):
    url = CH_URL + "?database=traffic_db&" + urllib.parse.urlencode({"query": query + " FORMAT JSONEachRow"})
    request = urllib.request.Request(url)
    request.add_header("X-ClickHouse-User", CH_AUTH[0])
    request.add_header("X-ClickHouse-Key", CH_AUTH[1])
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            text = response.read().decode("utf-8")
            return [json.loads(line) for line in text.splitlines() if line.strip()]
    except Exception as exc:
        return [{"error": str(exc)}]


PAGE = """<!doctype html>
<html lang="tr">
<head>
  <meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Trafik Kontrol Dashboard</title>
  <style>
    body{font-family:Segoe UI,Arial;margin:0;background:#0b1220;color:#e8eef8}
    header{padding:18px 24px;background:#111c2e;border-bottom:1px solid #263650}
    h1{margin:0;font-size:22px}.cards{display:grid;grid-template-columns:repeat(5,minmax(150px,1fr));gap:12px;padding:16px 24px}
    .card{background:#17243a;border-radius:10px;padding:14px}.card b{display:block;font-size:24px;margin-top:6px}
    section{padding:8px 24px 18px}table{width:100%;border-collapse:collapse;background:#111c2e}
    th,td{padding:8px;border-bottom:1px solid #263650;text-align:left;font-size:13px}
    th{color:#93a7c7}.ok{color:#66d9a5}.warn{color:#ffd166}
  </style>
</head>
<body>
<header><h1>Trafik Kontrol Canli Izleme</h1></header>
<div class="cards" id="cards"></div>
<section><h2>Son kavsak telemetrisi</h2><table><thead><tr><th>Kavsak</th><th>Sim. sn</th><th>Arac</th><th>Duran</th><th>Kuyruk (m)</th><th>Bekleme</th><th>Hiz</th><th>Plan</th></tr></thead><tbody id="telemetry"></tbody></table></section>
<section><h2>Kontrol degisimleri</h2><table><thead><tr><th>Kavsak</th><th>Komut zamani</th><th>Eski plan</th><th>Yeni plan</th><th>Karar gecikmesi</th><th>Neden</th></tr></thead><tbody id="commands"></tbody></table></section>
<section><h2>Akis sagligi</h2><table><thead><tr><th>Pipeline</th><th>Kayit/batch</th><th>Kayit/saniye</th><th>Isleme ms</th><th>En buyuk kaynak boslugu</th><th>Sureklilik</th><th>Kayit zamani</th><th>Kaynak son zaman</th></tr></thead><tbody id="pipeline"></tbody></table></section>
<script>
async function load(){
 const [s,t,c,p]=await Promise.all(['/api/status','/api/telemetry','/api/commands','/api/pipeline'].map(x=>fetch(x).then(r=>r.json())));
 document.getElementById('cards').innerHTML=(s.cards||[]).map(x=>`<div class="card">${x.label}<b>${x.value}</b></div>`).join('');
 document.getElementById('telemetry').innerHTML=(t.rows||[]).map(r=>`<tr><td>${r.tls_id}</td><td>${r.sim_time}</td><td>${r.vehicle_count}</td><td>${r.halting_vehicles}</td><td>${r.queue_length_m}</td><td>${r.avg_waiting_sec}</td><td>${r.avg_speed_ms}</td><td>${r.current_program}</td></tr>`).join('');
 document.getElementById('commands').innerHTML=(c.rows||[]).map(r=>`<tr><td>${r.tls_id}</td><td>${r.command_timestamp}</td><td>${r.previous_program}</td><td>${r.target_program}</td><td>${r.decision_latency_ms} ms</td><td>${r.reason}</td></tr>`).join('');
 document.getElementById('pipeline').innerHTML=(p.rows||[]).map(r=>`<tr><td>${r.pipeline_name}</td><td>${r.processed_records}</td><td>${r.records_per_second}</td><td>${r.processing_time_ms}</td><td>${r.max_source_gap_ms} ms</td><td class="${r.continuity_ok?'ok':'warn'}">${r.continuity_ok?'Surekli':'Kesinti riski'}</td><td>${r.recorded_at}</td><td>${r.source_last_timestamp}</td></tr>`).join('');
}
load();setInterval(load,5000);
</script>
</body></html>"""


class Handler(BaseHTTPRequestHandler):
    def send_json(self, payload):
        data = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/":
            data = PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        elif path == "/api/status":
            latest = clickhouse_query("SELECT corr_id FROM (SELECT corridor_id AS corr_id FROM simulation_runs ORDER BY created_at DESC LIMIT 1)")
            pipeline = clickhouse_query("SELECT count() AS count, max(recorded_at) AS latest FROM pipeline_metrics")
            e2e = clickhouse_query("SELECT avg(end_to_end_latency_ms) AS avg_latency FROM command_applications")
            avg_latency = e2e[0].get("avg_latency") if e2e else None
            avg_latency = float(avg_latency) if avg_latency is not None else 0.0
            self.send_json({"cards": [
                {"label": "Aktif koridor", "value": latest[0].get("corr_id", "-") if latest and "corr_id" in latest[0] else "-"},
                {"label": "Pipeline kayit", "value": pipeline[0].get("count", 0) if pipeline else 0},
                {"label": "Son veri kaydi", "value": pipeline[0].get("latest", "-") if pipeline else "-"},
                {"label": "Ort. uçtan uca gecikme", "value": f"{round(avg_latency, 2)} ms"},
                {"label": "Kavsak sayisi", "value": "3"},
            ]})
        elif path == "/api/telemetry":
            rows = clickhouse_query("SELECT tls_id, sim_time, vehicle_count, halting_vehicles, queue_length_m, avg_waiting_sec, avg_speed_ms, current_program FROM raw_telemetry WHERE event_timestamp >= now() - INTERVAL 120 SECOND ORDER BY event_timestamp DESC LIMIT 30")
            self.send_json({"rows": rows})
        elif path == "/api/commands":
            rows = clickhouse_query("SELECT tls_id, command_timestamp, previous_program, target_program, decision_latency_ms, reason FROM signal_commands ORDER BY command_timestamp DESC LIMIT 30")
            self.send_json({"rows": rows})
        elif path == "/api/pipeline":
            rows = clickhouse_query("SELECT pipeline_name, processed_records, records_per_second, processing_time_ms, recorded_at, source_last_timestamp, max_source_gap_ms, continuity_ok FROM pipeline_metrics ORDER BY recorded_at DESC LIMIT 40")
            self.send_json({"rows": rows})
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, _format, *_args):
        return


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8088), Handler)
    print("Dashboard: http://localhost:8088")
    server.serve_forever()
