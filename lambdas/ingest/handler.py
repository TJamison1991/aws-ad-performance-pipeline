import os
import json
import boto3

def handler(event, context):
    # Read the bucket name from an environment variable
    bucket_name = os.environ['RAW_BUCKET']
    # Create an S3 client
    s3_client = boto3.client('s3')
    # Putting an object into the S3 bucket
    s3_client.put_object(
        Bucket=bucket_name,
        Key="test/hello.json",
        Body=json.dumps({"message": "Hello, World!", "source": "ingest-lambda"})
    )
    return {"status": "ok"}
