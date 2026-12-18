import os
import json
from datetime import date, timedelta

import boto3

from ad_data import generate_day, PLATFORMS, CLIENTS

def handler(event, context):
    today = date.today()
    yesterday = today - timedelta(days=1)
    if "date" in event:
        run_date = date.fromisoformat(event["date"])
    else:
        run_date = yesterday
    print(f"Ingesting data for {run_date}")

    s3_client = boto3.client("s3")
    bucket_name = os.environ["RAW_BUCKET"]
    files_written = 0

    for platform in PLATFORMS:
        for client in CLIENTS:
            payload = generate_day(platform, client, run_date)
            key = f"{platform}/dt={run_date.isoformat()}/{client}.json"
            s3_client.put_object(
                Bucket=bucket_name,
                Key=key,
                Body=json.dumps(payload)
            )
            files_written += 1

    print(f"Wrote {files_written} files for {run_date}")
    return {"date": run_date.isoformat(), "files_written": files_written}