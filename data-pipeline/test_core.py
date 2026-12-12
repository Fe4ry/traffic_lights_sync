import json
import time
from datetime import datetime, timezone
from kafka import KafkaProducer, KafkaConsumer
import clickhouse_connect

# --- BLOK 1: Kafka'ya 1 Test Mesajı Gönder (Producer) ---
producer = KafkaProducer(
    bootstrap_servers="localhost:9094",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# ClickHouse'daki raw_telemetry sütunlarıyla birebir aynı anahtarlar
row = {
    "corridor_id": "gebze_cd",
    "run_mode": "test",
    "scenario": "baglanti_testi",
    "event_id": "evt_test_1",
    "tls_id": "TLS_1",
    "edge_id": "e1",
    "road_role": "ana_yol",
    "lane_count": 2,
    "current_program": "dengeli",
    "sim_time": 1.0,
    "event_timestamp": int(time.time() * 1000),  # JSON içinde milisaniye
    "vehicle_count": 10,
    "halting_vehicles": 4,
    "avg_speed_ms": 5.5,
    "avg_waiting_sec": 12.0,
}

producer.send("traffic-raw-events", value=row)
producer.flush()
print("1) Kafka'ya mesaj gönderildi.")

# --- BLOK 2: Kafka'dan O Mesajı Geri Oku (Consumer) ---
consumer = KafkaConsumer(
    "traffic-raw-events",
    bootstrap_servers="localhost:9094",
    auto_offset_reset="earliest",
    consumer_timeout_ms=3000,
)

msg = next(consumer)
received = json.loads(msg.value.decode("utf-8"))
print(f"2) Kafka'dan okundu -> tls_id: {received['tls_id']}, araç: {received['vehicle_count']}")

# --- BLOK 3: ClickHouse'a Kaydet ve Doğrula (Sink) ---
# JSON'daki milisaniyeyi ClickHouse DateTime64(3) objesine çeviriyoruz
received["event_timestamp"] = datetime.fromtimestamp(
    received["event_timestamp"] / 1000.0, tz=timezone.utc
)

ch = clickhouse_connect.get_client(
    host="localhost",
    port=8123,
    username="default",
    password="traffic_pass",
    database="traffic_db",
)

ch.insert(
    "raw_telemetry",
    [list(received.values())],
    column_names=list(received.keys()),
)

count = ch.query("SELECT count() FROM raw_telemetry").result_rows[0][0]
print(f"3) ClickHouse'a yazıldı -> Toplam satır sayısı: {count}")
