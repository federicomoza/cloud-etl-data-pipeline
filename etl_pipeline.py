"""
Cloud ETL Data Pipeline
-----------------------
Extracts current weather telemetry from the Open-Meteo public API (or offline
sample payloads), transforms & validates records, loads them into a SQLite
warehouse, and optionally exports a JSON snapshot to AWS S3.
"""

from __future__ import annotations

import argparse
from contextlib import closing
import json
import os
import sqlite3
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

CITIES: list[dict[str, Any]] = [
    {"city": "Bogota", "country": "CO", "lat": 4.7110, "lon": -74.0721},
    {"city": "Madrid", "country": "ES", "lat": 40.4168, "lon": -3.7038},
    {"city": "New York", "country": "US", "lat": 40.7128, "lon": -74.0060},
    {"city": "Tokyo", "country": "JP", "lat": 35.6762, "lon": 139.6503},
    {"city": "Sao Paulo", "country": "BR", "lat": -23.5505, "lon": -46.6333},
]

OFFLINE_SAMPLE_PAYLOADS: list[dict[str, Any]] = [
    {"city": "Bogota", "country": "CO", "temperature_c": 16.5, "windspeed_kmh": 11.2, "humidity_pct": 68},
    {"city": "Madrid", "country": "ES", "temperature_c": 24.0, "windspeed_kmh": 9.4, "humidity_pct": 42},
    {"city": "New York", "country": "US", "temperature_c": 19.2, "windspeed_kmh": 14.8, "humidity_pct": 55},
    {"city": "Tokyo", "country": "JP", "temperature_c": 27.4, "windspeed_kmh": 12.0, "humidity_pct": 71},
    {"city": "Sao Paulo", "country": "BR", "temperature_c": 22.1, "windspeed_kmh": 8.5, "humidity_pct": 63},
]


@dataclass(frozen=True)
class WeatherRecord:
    city: str
    country: str
    temperature_c: float
    temperature_f: float
    windspeed_kmh: float
    humidity_pct: int
    comfort_level: str
    ingested_at_utc: str


def classify_comfort(temp_c: float) -> str:
    """Classify thermal comfort band from temperature in Celsius."""
    if temp_c < 12.0:
        return "Cold"
    if temp_c < 22.0:
        return "Mild"
    if temp_c < 29.0:
        return "Warm"
    return "Hot"


def extract_weather_data(offline: bool = False, timeout: int = 10) -> list[dict[str, Any]]:
    """Extract raw weather payloads from Open-Meteo API or offline fixture."""
    if offline:
        return [dict(item) for item in OFFLINE_SAMPLE_PAYLOADS]

    records: list[dict[str, Any]] = []
    for city_info in CITIES:
        url = (
            "https://api.open-meteo.com/v1/forecast"
            f"?latitude={city_info['lat']}&longitude={city_info['lon']}"
            "&current=temperature_2m,relative_humidity_2m,wind_speed_10m"
        )
        try:
            with urllib.request.urlopen(url, timeout=timeout) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            current = payload.get("current", {})
            records.append(
                {
                    "city": city_info["city"],
                    "country": city_info["country"],
                    "temperature_c": float(current["temperature_2m"]),
                    "windspeed_kmh": float(current["wind_speed_10m"]),
                    "humidity_pct": int(current["relative_humidity_2m"]),
                }
            )
        except (urllib.error.URLError, KeyError, ValueError) as exc:
            print(f"[WARN] Failed to fetch {city_info['city']}: {exc}")
    return records


def transform_records(raw_records: list[dict[str, Any]]) -> list[WeatherRecord]:
    """Validate, enrich, and normalize raw weather payloads."""
    now_utc = datetime.now(timezone.utc).isoformat(timespec="seconds")
    transformed: list[WeatherRecord] = []

    for row in raw_records:
        city = str(row.get("city", "")).strip()
        country = str(row.get("country", "")).strip().upper()
        if not city or len(country) != 2:
            continue

        temp_c = round(float(row["temperature_c"]), 2)
        if not (-90.0 <= temp_c <= 65.0):
            continue

        wind = max(0.0, round(float(row["windspeed_kmh"]), 2))
        humidity = min(100, max(0, int(row["humidity_pct"])))
        temp_f = round((temp_c * 9.0 / 5.0) + 32.0, 2)

        transformed.append(
            WeatherRecord(
                city=city,
                country=country,
                temperature_c=temp_c,
                temperature_f=temp_f,
                windspeed_kmh=wind,
                humidity_pct=humidity,
                comfort_level=classify_comfort(temp_c),
                ingested_at_utc=now_utc,
            )
        )

    return transformed


def load_to_sqlite(records: list[WeatherRecord], db_path: Path) -> int:
    """Create schema if needed and insert transformed weather records."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS weather_observations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                city TEXT NOT NULL,
                country TEXT NOT NULL,
                temperature_c REAL NOT NULL,
                temperature_f REAL NOT NULL,
                windspeed_kmh REAL NOT NULL,
                humidity_pct INTEGER NOT NULL,
                comfort_level TEXT NOT NULL,
                ingested_at_utc TEXT NOT NULL
            )
            """
        )
        conn.executemany(
            """
            INSERT INTO weather_observations (
                city, country, temperature_c, temperature_f,
                windspeed_kmh, humidity_pct, comfort_level, ingested_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    r.city,
                    r.country,
                    r.temperature_c,
                    r.temperature_f,
                    r.windspeed_kmh,
                    r.humidity_pct,
                    r.comfort_level,
                    r.ingested_at_utc,
                )
                for r in records
            ],
        )
        conn.commit()
    return len(records)


def upload_to_s3(records: list[WeatherRecord], bucket: str, prefix: str = "weather/raw") -> str:
    """Upload a timestamped JSON snapshot to AWS S3 using boto3."""
    import boto3  # Imported lazily so local runs work without AWS SDK

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    key = f"{prefix.rstrip('/')}/weather_{timestamp}.json"
    body = json.dumps([asdict(r) for r in records], indent=2).encode("utf-8")

    s3_client = boto3.client("s3")
    s3_client.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
    return f"s3://{bucket}/{key}"


def summarize_warehouse(db_path: Path) -> list[dict[str, Any]]:
    """Run an analytical summary query over the SQLite warehouse."""
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT
                city,
                country,
                COUNT(*) AS observations,
                ROUND(AVG(temperature_c), 2) AS avg_temp_c,
                MAX(comfort_level) AS latest_comfort
            FROM weather_observations
            GROUP BY city, country
            ORDER BY avg_temp_c DESC
            """
        ).fetchall()
    return [dict(r) for r in rows]


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Cloud Weather ETL Pipeline.")
    parser.add_argument("--offline", action="store_true", help="Use local sample payloads instead of live API.")
    parser.add_argument("--db", default="data/warehouse.db", help="Path to SQLite warehouse file.")
    parser.add_argument("--s3-bucket", default=os.getenv("AWS_S3_BUCKET", ""), help="Optional AWS S3 bucket name.")
    args = parser.parse_args()

    raw = extract_weather_data(offline=args.offline)
    transformed = transform_records(raw)
    inserted = load_to_sqlite(transformed, Path(args.db))
    print(f"[INFO] Loaded {inserted} records into {args.db}")

    if args.s3_bucket:
        s3_uri = upload_to_s3(transformed, args.s3_bucket)
        print(f"[INFO] Uploaded JSON snapshot to {s3_uri}")

    summary = summarize_warehouse(Path(args.db))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
