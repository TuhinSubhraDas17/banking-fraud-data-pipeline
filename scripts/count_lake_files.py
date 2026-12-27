"""Count the Parquet files in the silver and gold transaction tables."""
import os

import boto3
from dotenv import load_dotenv

load_dotenv()
s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    aws_access_key_id=os.environ["S3_ACCESS_KEY"],
    aws_secret_access_key=os.environ["S3_SECRET_KEY"],
    region_name="us-east-1",
)
for prefix in ("silver/transactions/", "gold/fct_transactions/"):
    live = leftover = size = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="lake", Prefix=prefix):
        for obj in page.get("Contents", []):
            if ".spark-staging" in obj["Key"]:
                leftover += 1
            elif obj["Key"].endswith(".parquet"):
                live += 1
                size += obj["Size"]
    print(f"{prefix} {live} files, {size / 1e6:.0f} MB, {leftover} leftover staging objects")