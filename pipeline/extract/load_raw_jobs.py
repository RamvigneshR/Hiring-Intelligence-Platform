import io
import json
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import text

from config.db import get_engine
from config.settings import S3_BUCKET_NAME, validate
from utils.logger import get_logger
from utils.s3_client import get_s3_client


def get_unloaded_keys(conn, s3, run_date: str) -> list[str]:
    prefix = f"raw/years={run_date[:4]}/months={run_date[4:6]}/days={run_date[6:8]}/"
    items = s3.list_objects_v2(Bucket=S3_BUCKET_NAME, Prefix=prefix).get("Contents", [])
    all_keys = [i["Key"] for i in items if i["Key"].endswith(".parquet")]

    loaded = {
        row[0]
        for row in conn.execute(
            text("SELECT file_path FROM raw.etl_file_load WHERE layer='raw' AND status='success' AND run_date=:d"),
            {"d": run_date},
        )
    }
    return [k for k in all_keys if f"s3://{S3_BUCKET_NAME}/{k}" not in loaded]


def load_raw_jobs(run_date: str) -> int:
    validate()
    logger = get_logger("load_raw_jobs", run_date)
    s3 = get_s3_client()
    total_rows = 0

    with get_engine().begin() as conn:
        keys = get_unloaded_keys(conn, s3, run_date)
        if not keys:
            logger.info(f"No new S3 files for run_date={run_date}")
            return 0

        for key in keys:
            s3_uri = f"s3://{S3_BUCKET_NAME}/{key}"
            body = s3.get_object(Bucket=S3_BUCKET_NAME, Key=key)["Body"].read()
            df = pd.read_parquet(io.BytesIO(body))
            records = df.where(pd.notnull(df), None).to_dict(orient="records")

            rows = [
                {
                    "job_id": job.get("slug"),
                    "payload": json.dumps(job, default=str),
                    "page": 1,
                    "run_date": run_date,
                }
                for job in records
            ]

            conn.execute(
                text("""
                    INSERT INTO raw.raw_jobs (job_id, payload, page, run_date)
                    VALUES (:job_id, CAST(:payload AS jsonb), :page, :run_date)
                    ON CONFLICT (job_id, run_date) DO NOTHING
                """),
                rows,
            )
            conn.execute(
                text("""
                    INSERT INTO raw.etl_file_load (file_path, run_date, layer, status, row_count)
                    VALUES (:path, :run_date, 'raw', 'success', :count)
                    ON CONFLICT (file_path) DO UPDATE
                    SET status='success', row_count=:count, loaded_at=now()
                """),
                {"path": s3_uri, "run_date": run_date, "count": len(rows)},
            )
            total_rows += len(rows)
            logger.info(f"Loaded {s3_uri}: {len(rows)} rows")

    logger.info(f"Total loaded for run_date={run_date}: {total_rows} rows")
    return total_rows


if __name__ == "__main__":
    load_raw_jobs(datetime.now(timezone.utc).strftime("%Y%m%d"))
