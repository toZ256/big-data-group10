# Deteksi Fraud Real-Time Mobile Money (PaySim1)

Proyek implementasi end-to-end Big Data menggunakan arsitektur **Hybrid Docker** yang ramah Windows (bebas error `winutils.exe` / `HADOOP_HOME`):

- **Docker Compose (`kafka` + `spark`):**
  - **Apache Kafka 3.8.0 (KRaft mode)** tanpa Zookeeper (`localhost:9092` dari Windows, `kafka:29092` internal container).
  - **Apache Spark 3.5.3 (PySpark Structured Streaming)** membaca stream JSON, menghitung *Rule-Based Risk Scoring*, dan menulis file Parquet terpartisi ke `./data/parquet/scored_transactions`.
- **Windows Host (`venv`):**
  - **`producer.py`**: Mengirim transaksi CSV PaySim1 (atau mode `--demo` / `--synthetic`) ke Kafka topic `paysim-transactions` dengan partition key `nameOrig`.
  - **`dashboard.py`**: Dashboard interaktif **Streamlit + DuckDB + Plotly** yang membaca hasil Parquet secara real-time.

---

## Struktur Proyek

```text
.
├── docker-compose.yml
├── requirements.txt
├── README.md
├── reset_demo.ps1
├── data/
│   ├── raw/                  # PS_20174392719_1491204439457_log.csv
│   ├── parquet/              # Output Parquet terpartisi dari Spark
│   └── checkpoint/           # Checkpoint Structured Streaming
├── spark_app/
│   └── stream_processor.py   # PySpark Structured Streaming
├── producer.py               # Kafka Producer (Windows)
└── dashboard.py              # Dashboard Streamlit + DuckDB + Plotly (Windows)
```

---

## Persiapan Awal (Sekali Saja)

1. Pastikan **Docker Desktop** sudah menyala.
2. Pastikan dataset `PS_20174392719_1491204439457_log.csv` berada di folder `data/raw/`.
3. Aktifkan virtual environment Python di Windows:
   ```powershell
   .\venv\Scripts\Activate.ps1
   ```
   *(Jika belum ada, buat dengan `python -m venv venv` lalu `pip install -r requirements.txt`.)*

---

## Panduan Menjalankan Demo (3 Terminal di Windows)

### Terminal 1 — Infrastruktur Streaming (Kafka + Spark di Docker)
Jalankan container Kafka dan Spark (tunggu hingga Spark selesai mengunduh dependency Kafka dan mulai memproses batch):
```powershell
docker compose up
```
*(Atau gunakan `docker compose up -d` dan pantau log dengan `docker compose logs -f spark`.)*

### Terminal 2 — Dashboard Interaktif (Streamlit)
Aktifkan `venv` lalu jalankan dashboard:
```powershell
.\venv\Scripts\Activate.ps1
streamlit run dashboard.py
```
Buka browser di `http://localhost:8501` dan pastikan toggle **Auto-Refresh (3 detik)** aktif.

### Terminal 3 — Kafka Producer (Replay Transaksi PaySim1)
Aktifkan `venv` lalu pilih salah satu mode:

- **Mode Demo Kelas (Direkomendasikan — alert fraud langsung muncul dalam beberapa detik):**
  ```powershell
  .\venv\Scripts\Activate.ps1
  python producer.py --demo --rate 300
  ```
- **Mode Full CSV (Replay berurutan dari awal dataset):**
  ```powershell
  python producer.py --rate 500
  ```
- **Mode Synthetic (Jika tanpa file CSV):**
  ```powershell
  python producer.py --synthetic --rate 100
  ```

---

## Reset Sebelum Demo Baru

Jika ingin mengosongkan output Parquet dan checkpoint Spark sebelum presentasi berikutnya:
```powershell
docker compose down
.\reset_demo.ps1
```
Lalu jalankan ulang `docker compose up`.
