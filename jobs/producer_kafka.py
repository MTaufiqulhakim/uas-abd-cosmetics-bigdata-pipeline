import csv
import json
import time
from pathlib import Path
from kafka import KafkaProducer

BASE_DIR = Path(__file__).resolve().parent.parent
CSV_SOURCE = BASE_DIR / "data" / "2019-Nov.csv"
JSONL_OUTPUT = BASE_DIR / "data" / "event_cosmetics.jsonl"
TARGET_DATE = "2019-11-29"  # Black Friday (194K+ baris valid, urut waktu)
MAX_EVENTS = 120_000
TOPIC = "transaksi"
BOOTSTRAP_SERVERS = "localhost:9092"


def build_jsonl():
    print(f"[1/2] Membuat subset {MAX_EVENTS:,} event ({TARGET_DATE}) dari {CSV_SOURCE} ...")
    count = 0
    with open(CSV_SOURCE, mode="r", encoding="utf-8", newline="") as fin, \
         open(JSONL_OUTPUT, mode="w", encoding="utf-8", newline="\n") as fout:
        reader = csv.DictReader(fin)
        for row in reader:
            event_time = (row.get("event_time") or "").strip()
            if not event_time.startswith(TARGET_DATE):
                continue

            try:
                price = float(row.get("price") or 0)
            except ValueError:
                continue
            if price <= 0:
                continue

            event_type = (row.get("event_type") or "").strip()
            product_id = (row.get("product_id") or "").strip()
            user_session = (row.get("user_session") or "").strip() or "unknown_session"
            brand = (row.get("brand") or "").strip().lower() or "unknown"

            # Format ISO-8601: "2019-11-29 12:30:15 UTC" -> "2019-11-29T12:30:15"
            waktu_iso = event_time.replace(" UTC", "").replace(" ", "T")

            payload = {
                "id_transaksi": f"{user_session}_{product_id}",
                "waktu": waktu_iso,
                "kategori": brand,
                "nilai": round(price, 2),
                "event_type": event_type,
            }
            fout.write(json.dumps(payload) + "\n")
            count += 1
            if count >= MAX_EVENTS:
                break

    print(f"      Selesai! {count:,} baris tersimpan di {JSONL_OUTPUT}")
    return count


def produce_to_kafka():
    print(f"[2/2] Mengirim pesan ke Kafka ({BOOTSTRAP_SERVERS}, topic='{TOPIC}') ...")
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: v.encode("utf-8"),
        acks=1,
        linger_ms=10,
        batch_size=65536,
    )

    t0 = time.time()
    sent = 0
    with open(JSONL_OUTPUT, mode="r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            producer.send(TOPIC, value=line)
            sent += 1
            if sent % 20_000 == 0:
                elapsed = time.time() - t0
                print(f"      Terkirim {sent:,} pesan ({elapsed:.1f} dtk)...")

    producer.flush()
    producer.close()
    elapsed = time.time() - t0
    print(f"      SELESAI! Total {sent:,} pesan terkirim ke topic '{TOPIC}' dalam {elapsed:.1f} detik.")


if __name__ == "__main__":
    if not JSONL_OUTPUT.exists() or JSONL_OUTPUT.stat().st_size == 0:
        build_jsonl()
    else:
        print(f"[1/2] File {JSONL_OUTPUT} sudah ada, langsung kirim ke Kafka...")
    produce_to_kafka()