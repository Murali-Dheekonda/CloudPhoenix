import hashlib
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_FILE = PROJECT_ROOT / "data" / "source" / "transactions.jsonl"
RAW_DIR = PROJECT_ROOT / "data" / "raw"


def ingest_data():
    if not SOURCE_FILE.exists():
        raise FileNotFoundError(SOURCE_FILE)

    RAW_DIR.mkdir(parents=True, exist_ok=True)

    payload = SOURCE_FILE.read_bytes()
    checksum = hashlib.sha256(payload).hexdigest()

    destination = RAW_DIR / f"batch_{checksum}.jsonl"

    if destination.exists():
        print("Duplicate batch detected. Ingestion skipped.")
        return

    destination.write_bytes(payload)

    print("CloudPhoenix: Ingestion successful")
    print(f"Source: {SOURCE_FILE.name}")
    print(f"Bytes ingested: {len(payload)}")
    print(f"SHA-256: {checksum}")
    print(f"Stored at: {destination}")


if __name__ == "__main__":
    ingest_data()

    