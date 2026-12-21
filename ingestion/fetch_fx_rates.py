"""Fetch ECB-sourced FX rates from the Frankfurter API and land the raw JSON.

Raw-layer rule: store the API response untouched. Parsing happens in bronze.
Rates exist for working days only, so silver must forward-fill weekends.
"""
import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import requests
from botocore.exceptions import ClientError
from dotenv import load_dotenv

API = "https://api.frankfurter.dev/v1"
DEFAULT_SYMBOLS = "USD,GBP,INR,CHF,JPY"


def fetch(start: str, end: str, base: str, symbols: str) -> dict:
    resp = requests.get(
        f"{API}/{start}..{end}",
        params={"base": base, "symbols": symbols},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def save_local(payload: dict, start: str, end: str, out_dir: str) -> Path:
    path = Path(out_dir) / f"fx_rates_{start}_{end}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def upload_s3(path: Path, key: str) -> None:
    bucket = os.environ["S3_BUCKET"]
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)
    s3.upload_file(str(path), bucket, key)
    print(f"Uploaded to s3://{bucket}/{key}")


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description="Fetch FX rates to the raw layer")
    parser.add_argument("--start", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="YYYY-MM-DD")
    parser.add_argument("--base", default="EUR")
    parser.add_argument("--symbols", default=DEFAULT_SYMBOLS)
    parser.add_argument("--out-dir", default="data/raw/fx")
    args = parser.parse_args()

    payload = fetch(args.start, args.end, args.base, args.symbols)
    path = save_local(payload, args.start, args.end, args.out_dir)
    print(f"Saved {path} ({len(payload.get('rates', {}))} dates)")

    if os.getenv("S3_ENDPOINT"):
        ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        upload_s3(path, f"raw/fx/ingest_date={ingest_date}/{path.name}")


if __name__ == "__main__":
    main()