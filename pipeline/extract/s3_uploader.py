import io
from datetime import datetime
from utils.s3_client import get_s3_client
from utils.logger import get_logger
import pandas as pd
import os
from dotenv import load_dotenv
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent.parent

env_path = BASE_DIR / f".env"
load_dotenv(dotenv_path=env_path, override=True)


def upload_jobs_to_s3(records,run_id="default"):
    logger=get_logger("s3_uploader",run_id)
    df = pd.DataFrame(records)
    today = datetime.now()
    bucket_name = os.getenv("S3_BUCKET_NAME","hiring-intel-lake")
    s3_key = f"raw/years={today.year}/months={today.month:02d}/days={today.day:02d}/arbeitnow_jobs_{today.strftime('%Y%m%d_%H%M%S')}.parquet"
    parquet_buffer = io.BytesIO()
    df.to_parquet(parquet_buffer,index=False,engine='pyarrow')
    s3_client = get_s3_client(run_id)
    s3_client.put_object(
        Bucket=bucket_name, 
        Key=s3_key, 
        Body=  parquet_buffer.getvalue()
    )

    logger.info(f"Uploaded {len(records)} records to S3 bucket '{bucket_name}' with key '{s3_key}'")    