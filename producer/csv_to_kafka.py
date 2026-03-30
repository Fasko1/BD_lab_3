import csv
import glob
import json
import os
import time
from pathlib import Path

from kafka import KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "mock_data_topic")
DATA_DIR = Path(os.getenv("DATA_DIR", "./data"))
SEND_DELAY_SECONDS = float(os.getenv("SEND_DELAY_SECONDS", "0.05"))


def discover_csv_files(data_dir: Path) -> list[str]:
    patterns = [
        str(data_dir / "MOCK_DATA*.csv"),
        str(data_dir / "*.csv"),
    ]
    candidates = []
    for pattern in patterns:
        candidates.extend(glob.glob(pattern))

    csv_files = sorted({p for p in candidates if "MOCK_DATA" in os.path.basename(p)})

    if not csv_files:
        raise FileNotFoundError(f"Не найдены CSV-файлы MOCK_DATA*.csv в директории {data_dir}")

    return csv_files


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8") if key is not None else None,
        acks="all",
        retries=5,
    )


def normalize_row(row: dict) -> dict:
    normalized = {}
    for key, value in row.items():
        if value is None:
            normalized[key] = None
            continue

        value = value.strip()
        normalized[key] = value if value != "" else None

    return normalized


def send_csv_to_kafka(producer: KafkaProducer, csv_files: list[str]) -> int:
    total_sent = 0

    for file_path in csv_files:
        print(f"Обработка файла: {file_path}")

        with open(file_path, "r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)

            for row in reader:
                payload = normalize_row(row)

                sale_id = payload.get("id")
                future = producer.send(
                    KAFKA_TOPIC,
                    key=sale_id,
                    value=payload,
                )
                future.get(timeout=30)

                total_sent += 1

                if total_sent % 500 == 0:
                    print(f"Отправлено сообщений: {total_sent}")

                if SEND_DELAY_SECONDS > 0:
                    time.sleep(SEND_DELAY_SECONDS)

    producer.flush()
    return total_sent


def main() -> None:
    print("=== CSV -> Kafka producer ===")
    print(f"KAFKA_BOOTSTRAP_SERVERS={KAFKA_BOOTSTRAP_SERVERS}")
    print(f"KAFKA_TOPIC={KAFKA_TOPIC}")
    print(f"DATA_DIR={DATA_DIR}")
    print(f"SEND_DELAY_SECONDS={SEND_DELAY_SECONDS}")

    csv_files = discover_csv_files(DATA_DIR)
    print("Найдены CSV-файлы:")
    for path in csv_files:
        print(f"  - {path}")

    producer = build_producer()
    try:
        total_sent = send_csv_to_kafka(producer, csv_files)
        print(f"Готово. Всего отправлено сообщений: {total_sent}")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
