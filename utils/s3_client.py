import os
import boto3
from utils.logger import get_logger

def get_s3_client(run_id: str = "default"):
   
    logger = get_logger("s3_client", run_id)

    endpoint_url = os.getenv("AWS_ENDPOINT_URL")
    region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

    client_kwargs = {"region_name": region}
    if endpoint_url:
        client_kwargs["endpoint_url"] = endpoint_url
        logger.info(f"Connecting to local S3 emulator at {endpoint_url}")
    return boto3.client("s3", **client_kwargs)
        