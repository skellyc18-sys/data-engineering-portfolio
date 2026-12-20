from pathlib import Path
from datetime import datetime, timezone
import json
import hashlib
import os
from tempfile import NamedTemporaryFile

def build_raw_path(
        merchant_id: int,
        source_id: int,
        batch_id: str,
        extracted_at: datetime,
        base_path: Path = Path("data/raw")
) -> Path:

    if extracted_at.tzinfo is None or extracted_at.utcoffset() is None:
        raise ValueError("Datetime must contain timezone information")
    extracted_at = extracted_at.astimezone(timezone.utc)
    year = extracted_at.year
    path = (
        base_path
        /f"merchant_id={merchant_id}"
        /f"source_id={source_id}"
        /f"year={year}"
        /f"{batch_id}.json"
    )
    return path

SENSITIVE_FIELDS = {
    "token",
    "access_token",
    "refresh_token",
    "card_token",
    "card_number",
    "security_code",
    "cvv",
    "cvc",
    "password",
    "client_secret",
    "authorization",
    "api_key",
    "private_key",
    "public_key",
    "email",
    "phone",
    "identification",
    "cardholder"
}

def sanitize_data(data):
    sanitized_data = {}
    if isinstance(data, dict):
        for key, value in data.items():
            if key.lower() not in SENSITIVE_FIELDS:
                sanitized_data[key] = sanitize_data(value)
    elif isinstance(data, list):
        sanitized_data = []
        for item in data:
            sanitized_data.append(sanitize_data(item))
        return sanitized_data
    else:
        return data
    return sanitized_data

def serialize_data(data) -> bytes:
    return json.dumps(
        data,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False
    ).encode("utf-8")

def calculate_checksum(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()

def write_raw_file(path: Path, data: bytes) -> None:

    path.parent.mkdir(parents=True, exist_ok=True)

    temp_path = None

    try:
        with NamedTemporaryFile(
            mode="wb",
            dir=path.parent,
            suffix=".tmp",
            delete=False
        ) as temp_file:

            temp_path = Path(temp_file.name)
            temp_file.write(data)
            temp_file.flush()
            os.fsync(temp_file.fileno())

        if path.exists():
            raise FileExistsError(f"Raw file already exists: {path}")

        os.replace(temp_path, path)

    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)

def write_manifest(raw_path: Path, manifest: dict) -> Path:
    manifest_path = raw_path.with_suffix(".manifest")
    serialized = serialize_data(manifest)
    write_raw_file(path=manifest_path, data=serialized)
    return manifest_path

if __name__ == "__main__":

    path = build_raw_path(
        merchant_id=1,
        source_id=101,
        batch_id="batch_2026_12_12_a81f",
        extracted_at=datetime(
            2026, 12, 12,
            tzinfo=timezone.utc
        )
    )

    print(path)
    print(type(path))