"""Land the PaySim CSV in the raw layer of the lake, untouched."""
import argparse
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

from fetch_fx_rates import upload_s3  # reuse the S3 upload helper


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description="Upload PaySim CSV to the raw layer")
    parser.add_argument("--file", default="data/sample/paysim_500k.csv")
    args = parser.parse_args()

    path = Path(args.file)
    if not path.exists():
        raise SystemExit(f"File not found: {path}")

    ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    upload_s3(path, f"raw/paysim/ingest_date={ingest_date}/{path.name}")


if __name__ == "__main__":
    main()