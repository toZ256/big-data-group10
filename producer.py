"""Kafka producer for replaying PaySim1 CSV transactions or generating synthetic events."""

from __future__ import annotations

import argparse
import csv
import json
import random
import sys
import time
from pathlib import Path
from typing import Iterator

from kafka import KafkaProducer
from kafka.errors import KafkaError

DEFAULT_CSV_PATH = Path("data/raw/PS_20174392719_1491204439457_log.csv")
DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_TOPIC = "paysim-transactions"

TX_TYPES = ("PAYMENT", "CASH_IN", "DEBIT", "TRANSFER", "CASH_OUT")
TX_WEIGHTS = (0.34, 0.22, 0.01, 0.08, 0.35)


def parse_row(row: dict[str, str]) -> dict:
    """Convert a CSV row dict into typed JSON-serializable PaySim1 payload."""
    return {
        "step": int(row["step"]),
        "type": row["type"],
        "amount": float(row["amount"]),
        "nameOrig": row["nameOrig"],
        "oldbalanceOrg": float(row["oldbalanceOrg"]),
        "newbalanceOrig": float(row["newbalanceOrig"]),
        "nameDest": row["nameDest"],
        "oldbalanceDest": float(row["oldbalanceDest"]),
        "newbalanceDest": float(row["newbalanceDest"]),
        "isFraud": int(row["isFraud"]),
        "isFlaggedFraud": int(row["isFlaggedFraud"]),
    }


def iter_csv_stream(csv_path: Path) -> Iterator[dict]:
    """Stream transactions sequentially from the PaySim1 CSV file."""
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            yield parse_row(row)


def load_demo_batch(
    csv_path: Path,
    normal_target: int = 20_000,
    fraud_target: int = 2_000,
) -> list[dict]:
    """Load ~20k normal and ~2k fraud rows from CSV, then shuffle for live demo."""
    normal_rows: list[dict] = []
    fraud_rows: list[dict] = []

    print(
        f"[Producer] Menyiapkan mode --demo dari {csv_path} "
        f"(target: {normal_target:,} normal + {fraud_target:,} fraud)..."
    )
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            is_fraud = row["isFraud"] == "1"
            if is_fraud:
                if len(fraud_rows) < fraud_target:
                    fraud_rows.append(parse_row(row))
            elif len(normal_rows) < normal_target:
                normal_rows.append(parse_row(row))

            if len(normal_rows) >= normal_target and len(fraud_rows) >= fraud_target:
                break

    combined = normal_rows + fraud_rows
    random.shuffle(combined)
    print(
        f"[Producer] Batch demo siap: {len(normal_rows):,} normal + "
        f"{len(fraud_rows):,} fraud = {len(combined):,} transaksi (diacak)."
    )
    return combined


def generate_synthetic_tx(tx_id: int) -> dict:
    """Generate a synthetic PaySim1-formatted transaction (mix of normal & fraud)."""
    step = (tx_id // 500) + 1
    is_fraud_case = random.random() < 0.15

    if is_fraud_case:
        tx_type = random.choice(("TRANSFER", "CASH_OUT"))
        old_orig = round(random.uniform(50_000.0, 2_500_000.0), 2)
        amount = old_orig
        new_orig = 0.0
        old_dest = 0.0 if random.random() < 0.7 else round(random.uniform(1_000.0, 50_000.0), 2)
        new_dest = old_dest if tx_type == "TRANSFER" else round(old_dest + amount, 2)
        is_fraud = 1
        is_flagged = 1 if (tx_type == "TRANSFER" and amount > 200_000.0 and random.random() < 0.05) else 0
    else:
        tx_type = random.choices(TX_TYPES, weights=TX_WEIGHTS, k=1)[0]
        old_orig = round(random.uniform(1_000.0, 400_000.0), 2)
        amount = round(random.uniform(10.0, min(180_000.0, old_orig * 0.8)), 2)
        new_orig = round(old_orig + amount if tx_type == "CASH_IN" else max(0.0, old_orig - amount), 2)
        old_dest = 0.0 if tx_type == "PAYMENT" else round(random.uniform(5_000.0, 500_000.0), 2)
        new_dest = old_dest if tx_type == "PAYMENT" else round(old_dest + amount, 2)
        is_fraud = 0
        is_flagged = 0

    dest_prefix = "M" if tx_type == "PAYMENT" else "C"
    return {
        "step": step,
        "type": tx_type,
        "amount": amount,
        "nameOrig": f"C{1000000000 + random.randint(1, 999999)}",
        "oldbalanceOrg": old_orig,
        "newbalanceOrig": new_orig,
        "nameDest": f"{dest_prefix}{1000000000 + random.randint(1, 999999)}",
        "oldbalanceDest": old_dest,
        "newbalanceDest": new_dest,
        "isFraud": is_fraud,
        "isFlaggedFraud": is_flagged,
    }


def iter_synthetic_stream() -> Iterator[dict]:
    """Infinite stream of synthetic PaySim1 transactions."""
    idx = 0
    while True:
        idx += 1
        yield generate_synthetic_tx(idx)


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    """Create a KafkaProducer with JSON value and UTF-8 key serializers."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks=1,
        linger_ms=20,
        batch_size=32768,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="PaySim1 Kafka Producer (CSV replay / demo / synthetic fallback)"
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=DEFAULT_CSV_PATH,
        help=f"Path ke file CSV PaySim1 (default: {DEFAULT_CSV_PATH})",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=200.0,
        help="Target jumlah transaksi per detik (default: 200)",
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Campur ~20.000 normal + ~2.000 fraud dari CSV lalu acak agar alert cepat muncul",
    )
    parser.add_argument(
        "--synthetic",
        action="store_true",
        help="Gunakan generator data dummy berformat PaySim1",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Batas maksimal pesan yang dikirim (0 = tanpa batas / seluruh sumber)",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=DEFAULT_BOOTSTRAP_SERVERS,
        help=f"Alamat broker Kafka (default: {DEFAULT_BOOTSTRAP_SERVERS})",
    )
    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
        help=f"Nama topic Kafka (default: {DEFAULT_TOPIC})",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.rate <= 0:
        print("[Error] --rate harus lebih besar dari 0.", file=sys.stderr)
        return 1

    use_synthetic = args.synthetic
    if not use_synthetic and not args.csv.exists():
        print(
            f"[Peringatan] File CSV tidak ditemukan di '{args.csv}'. "
            "Beralih otomatis ke mode --synthetic.",
            flush=True,
        )
        use_synthetic = True

    if use_synthetic:
        print("[Producer] Mode: SYNTHETIC (data dummy skema PaySim1)", flush=True)
        tx_stream: Iterator[dict] = iter_synthetic_stream()
    elif args.demo:
        print("[Producer] Mode: DEMO (campuran acak normal + fraud CSV)", flush=True)
        tx_stream = iter(load_demo_batch(args.csv))
    else:
        print(f"[Producer] Mode: FULL CSV ({args.csv})", flush=True)
        tx_stream = iter_csv_stream(args.csv)

    try:
        producer = create_producer(args.bootstrap_servers)
    except KafkaError as exc:
        print(
            f"[Error] Gagal terhubung ke Kafka di {args.bootstrap_servers}: {exc}",
            file=sys.stderr,
        )
        return 1

    print(
        f"[Producer] Mengirim ke topic '{args.topic}' @ {args.rate:.0f} tx/detik "
        "(Tekan Ctrl+C untuk berhenti)...",
        flush=True,
    )

    sent_total = 0
    fraud_total = 0
    start_time = time.perf_counter()
    last_log_time = start_time
    interval_per_tx = 1.0 / args.rate

    try:
        for tx in tx_stream:
            producer.send(args.topic, key=tx["nameOrig"], value=tx)
            sent_total += 1
            if tx["isFraud"] == 1:
                fraud_total += 1

            if args.limit > 0 and sent_total >= args.limit:
                break

            # Pace throughput smoothly based on elapsed time vs expected schedule
            expected_elapsed = sent_total * interval_per_tx
            actual_elapsed = time.perf_counter() - start_time
            if expected_elapsed > actual_elapsed:
                time.sleep(expected_elapsed - actual_elapsed)

            now = time.perf_counter()
            if now - last_log_time >= 1.0:
                elapsed = now - start_time
                throughput = sent_total / elapsed if elapsed > 0 else 0.0
                print(
                    f"[Producer] Terkirim: {sent_total:,} tx | "
                    f"Fraud aktual: {fraud_total:,} | "
                    f"Throughput: {throughput:,.1f} tx/dtk",
                    flush=True,
                )
                last_log_time = now

    except KeyboardInterrupt:
        print("\n[Producer] Dihentikan oleh pengguna (Ctrl+C).", flush=True)
    finally:
        producer.flush(timeout=10)
        producer.close()
        total_elapsed = max(time.perf_counter() - start_time, 1e-6)
        print(
            f"[Producer] Selesai. Total terkirim: {sent_total:,} tx "
            f"(Fraud: {fraud_total:,}) dalam {total_elapsed:.1f} dtk "
            f"(rata-rata {sent_total / total_elapsed:,.1f} tx/dtk).",
            flush=True,
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
