# Proyek UAS Analisis Big Data: E-Commerce Cosmetics (REES46)

Pipeline analisis Big Data end-to-end berbasis Docker Compose untuk menganalisis 8,73 juta event transaksi e-commerce kosmetik (Oktober-November 2019) menggunakan **Hadoop HDFS & MapReduce Streaming**, **Apache Spark (SQL & DataFrame API)**, serta jalur bonus real-time **Apache Kafka -> Spark Structured Streaming -> Apache Cassandra**.

## Struktur Repositori

```text
.
├── docker-compose.yml          # Orkestrasi 9 container (Hadoop, Spark, Kafka, Cassandra)
├── nodemanager/
│   └── Dockerfile              # Image Hadoop 3.4.1 + Python 3 untuk Hadoop Streaming
├── cassandra/
│   └── init.cql                # Skema keyspace uas & tabel ringkasan_per_menit
├── jobs/
│   ├── mr_mapper.py            # Mapper Hadoop Streaming (kompatibel Python 3.6.8)
│   ├── mr_reducer.py           # Reducer/Combiner Hadoop Streaming (Python 3.6.8)
│   ├── 01_cleaning_batch.py    # Audit & pembersihan data mentah ke Parquet HDFS
│   ├── 02_analisis_batch.py    # Analisis PB-1 (Spark SQL), PB-2 & PB-3 (DataFrame API)
│   ├── producer_kafka.py       # Producer 120.000 event Black Friday ke Kafka
│   └── streaming.py            # Spark Structured Streaming Kafka -> Cassandra
├── viz/
│   ├── generate_charts.py      # Pembuat 6 grafik PNG + kolase ringkasan 2x2
│   └── charts/                 # Output 6 grafik visualisasi PNG
├── data/
│   ├── README_DATA.md          # Identitas, atribusi, dan panduan unduh dataset
│   └── output/                 # 10 file CSV hasil agregasi batch & streaming
└── docs/
    └── screenshots/            # Bukti eksekusi & kolase visualisasi
```

## Daftar 9 Service & Port UI

Seluruh versi image telah di-pin di `docker-compose.yml`:

| Service | Image | Port Host | Fungsi |
|---|---|---|---|
| `kafka` | `apache/kafka:4.3.1` | `9092` (host), `19092` (internal) | Broker Kafka (mode KRaft) |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.2` | `http://localhost:8081` | Web UI pemantauan topik & pesan Kafka |
| `cassandra` | `cassandra:5.0` | `9042` | Database NoSQL sink streaming (`uas.ringkasan_per_menit`) |
| `namenode` | `apache/hadoop:3.4.1` | `http://localhost:9870`, `8020` | HDFS NameNode UI & RPC |
| `datanode` | `apache/hadoop:3.4.1` | `http://localhost:9864` | HDFS DataNode UI |
| `resourcemanager` | `apache/hadoop:3.4.1` | `http://localhost:8088` | YARN ResourceManager UI |
| `nodemanager` | `uas-hadoop-python:3.4.1` (build `./nodemanager`) | `http://localhost:8042` | YARN NodeManager + Python 3 |
| `spark-master` | `apache/spark:3.5.9-python3` | `http://localhost:8080`, `7077`, `4040` | Spark Master UI, RPC & App UI |
| `spark-worker` | `apache/spark:3.5.9-python3` | `http://localhost:8082` | Spark Worker UI (2 cores, 3 GB RAM) |

## Prasyarat

- Docker Desktop / Docker Engine dengan Docker Compose v2 (rekomendasi minimal RAM 16 GB host / 10 GB WSL2).
- Python 3.10+ di mesin host untuk `producer_kafka.py` dan `generate_charts.py`:
  ```bash
  pip install kafka-python pandas numpy matplotlib seaborn
  ```

## Panduan Clean Run End-to-End

### 1. Clone Repositori & Siapkan Dataset

```bash
git clone https://github.com/MTaufiqulhakim/uas-abd-cosmetics-bigdata-pipeline
cd uas-abd-cosmetics-bigdata-pipeline
```

Unduh `2019-Oct.csv` dan `2019-Nov.csv` sesuai panduan di [data/README_DATA.md](data/README_DATA.md) lalu letakkan di dalam folder `data/`.

### 2. Jalankan Cluster Docker

```bash
docker compose up -d --build
docker compose ps
```

Pastikan seluruh 9 container berstatus `Up` / `healthy`, lalu verifikasi HDFS memiliki 1 *Live DataNode*:

```bash
docker exec namenode hdfs dfsadmin -report
```

### 3. Ingest Dataset Mentah ke HDFS

```bash
docker exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker exec namenode hdfs dfs -put -f /data/2019-Oct.csv /data/2019-Nov.csv /user/hadoop/raw/
docker exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

### 4. MapReduce Hadoop Streaming

Hitung distribusi `event_type` langsung dari data mentah di HDFS menggunakan mapper dan reducer Python 3.6.8:

```bash
docker exec namenode hdfs dfs -rm -r -f /user/hadoop/output_mr
docker exec namenode hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.1.jar \
  -files /jobs/mr_mapper.py,/jobs/mr_reducer.py \
  -input /user/hadoop/raw \
  -output /user/hadoop/output_mr \
  -mapper "python3 mr_mapper.py" \
  -combiner "python3 mr_reducer.py" \
  -reducer "python3 mr_reducer.py"

docker exec namenode hdfs dfs -cat /user/hadoop/output_mr/part-*
```

Total seluruh baris yang terhitung dari 4 jenis event harus tepat `8.738.120` baris.

### 5. Spark Batch (Cleaning & Analisis PB-1, PB-2, PB-3)

> **Manajemen RAM (Laptop 16 GB / WSL2 10 GB):** Hentikan sementara `resourcemanager`, `nodemanager`, dan `kafka-ui` sebelum menjalankan Spark Batch agar executor tidak terkena OOM (Exit 137).

```bash
docker compose stop resourcemanager nodemanager kafka-ui

# 5A. Cleaning & penyimpanan Parquet bersih (8.260.755 baris)
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 2g --driver-memory 1g \
  /opt/spark/jobs/01_cleaning_batch.py

# 5B. Analisis PB-1 (Spark SQL), PB-2 & PB-3 (DataFrame API)
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 2g --driver-memory 1g \
  /opt/spark/jobs/02_analisis_batch.py
```

Verifikasi 9 folder Parquet di HDFS dan 9 file CSV otomatis di `data/output/` (karena `./data:/data` ter-mount di `spark-master`):

```bash
docker exec namenode hdfs dfs -ls /user/hadoop/output
```

### 6. Jalur Bonus Streaming (Kafka -> Spark Structured Streaming -> Cassandra)

Nyalakan kembali `kafka-ui`, buat topik Kafka `transaksi`, lalu pastikan Cassandra berstatus `UN` sebelum menjalankan skema CQL:

```bash
docker compose start kafka-ui

docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:19092 \
  --create --if-not-exists \
  --topic transaksi --partitions 3 --replication-factor 1

docker exec cassandra nodetool status
```

Jalankan inisialisasi keyspace & tabel Cassandra:

```powershell
# PowerShell (Windows)
Get-Content cassandra/init.cql | docker exec -i cassandra cqlsh
```

```bash
# Bash (Linux / macOS)
docker exec -i cassandra cqlsh < cassandra/init.cql
```

Kirim `120.000` event Black Friday (`2019-11-29`) ke Kafka dari host:

```bash
python jobs/producer_kafka.py
```

Hapus checkpoint lama (jika ada) lalu jalankan Spark Structured Streaming:

```bash
docker exec spark-master rm -rf /tmp/spark_checkpoints/uas_streaming

docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 1536m --driver-memory 1g \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
  /opt/spark/jobs/streaming.py
```

Tunggu hingga seluruh micro-batch selesai dan log mencetak `[Micro-Batch N] Tidak ada data baru.`, lalu hentikan stream (`Ctrl+C`). Verifikasi jumlah baris unik (`24.775`) dan ekspor ke CSV:

```bash
docker exec cassandra cqlsh -e "SELECT COUNT(*) FROM uas.ringkasan_per_menit;"
docker exec cassandra cqlsh -e "COPY uas.ringkasan_per_menit (kategori, waktu_mulai, jumlah, total) TO '/tmp/pb3_streaming_cassandra.csv' WITH HEADER = TRUE;"
docker cp cassandra:/tmp/pb3_streaming_cassandra.csv data/output/pb3_streaming_cassandra.csv
```

### 7. Visualisasi & Nyalakan Kembali Seluruh Service

```bash
python viz/generate_charts.py
docker compose start resourcemanager nodemanager
docker compose ps
```

Skrip visualisasi menghasilkan 6 file PNG di `viz/charts/` serta kolase 2x2 di `docs/screenshots/09_charts_pb1_pb2_pb3.png`.

## Ringkasan Angka Resmi Hasil Analisis

| Komponen | Metrik Utama | Hasil Tervalidasi |
|---|---|---|
| **Data Cleaning** | Baris mentah -> baris bersih | `8.738.120` -> `8.260.755` baris (`94,54%`) |
| **PB-1 (Spark SQL)** | Total Pendapatan (Okt-Nov 2019) | `$2.741.752,61` (Okt `$1.210.921,55`, Nov `$1.530.831,06`, `+26,42%`) |
| **PB-1 (Spark SQL)** | Funnel Sesi (`1.809.375` sesi) | View `1.702.965` -> Cart `440.776` (`25,88%`) -> Purchase `65.894` (`14,95%`) |
| **PB-1 (Spark SQL)** | Cart Abandonment & AOV | Abandonment `87,82%` (Okt `89,40%`, Nov `86,13%`); AOV `$41,61`/sesi beli |
| **PB-2 (DataFrame API)** | Brand Teratas (bernama) | `runail` (`$148.254,68`), `grattol` (`$106.918,25`), `irisk` (`$92.470,89`), `uno` (`$86.341,78`), `strong` (`$67.867,90`, avg `$186,45`) |
| **PB-2 (DataFrame API)** | Transparansi `unknown` & Kategori | Brand `unknown` `$1.094.863,58` (`39,93%`); Top 15 `category_id` (dari 499) menyumbang `40,3%` revenue |
| **PB-3 (DataFrame API)** | Puncak Hari & Jam (UTC) | Hari: Kamis (`$489.839,19`) & Jumat (`$480.699,37`); Jam revenue: `11:00 UTC` (`$191.149,13`); Jam trafik: `19:00 UTC` (`539.843` event) |
| **PB-3 (DataFrame API)** | Lonjakan Promo Harian | Puncak `#1` `2019-11-22` (`$102.854,32`), `#2` `2019-11-24` (`$87.953,90`), `#3` `2019-11-08` (`$83.474,63`), Black Friday `2019-11-29` (`$78.179,16`) |
| **Bonus Streaming** | Kafka -> Spark -> Cassandra | `120.000` event `2019-11-29` -> `24.775` baris unik di `uas.ringkasan_per_menit` |
