"""AWS Glue dynamic PySpark bootloader.

Fetches an AI-generated PySpark script from Amazon S3 at runtime and executes
it within an initialized AWS Glue and Spark session.
"""

from __future__ import annotations

import sys
from typing import Any

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext


def parse_s3_uri(s3_uri: str) -> tuple[str, str]:
    """Split an S3 URI (`s3://bucket/key`) into non-empty `(bucket, key)`."""
    if not s3_uri.startswith("s3://"):
        raise ValueError(f"Expected an s3:// URI, got: {s3_uri!r}")
    path_stripped = s3_uri[len("s3://") :]
    if "/" not in path_stripped:
        raise ValueError(f"Expected an s3://bucket/key URI, got: {s3_uri!r}")
    bucket_name, script_key = path_stripped.split("/", 1)
    if not bucket_name or not script_key:
        raise ValueError(f"Expected non-empty bucket and key in S3 URI, got: {s3_uri!r}")
    return bucket_name, script_key


def load_script_from_s3(s3_uri: str) -> str:
    """Download a UTF-8 PySpark script body from Amazon S3."""
    bucket_name, script_key = parse_s3_uri(s3_uri)
    s3_client = boto3.client("s3")
    response = s3_client.get_object(Bucket=bucket_name, Key=script_key)
    return response["Body"].read().decode("utf-8")


def main() -> None:
    """Initialize the AWS Glue job, load dynamic PySpark logic, and execute it."""
    args: dict[str, Any] = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "SCRIPT_LOCATION",
            "INPUT_PATH",
            "OUTPUT_PATH",
        ],
    )

    sc = SparkContext.getOrCreate()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    input_path: str = args["INPUT_PATH"]
    output_path: str = args["OUTPUT_PATH"]
    script_location: str = args["SCRIPT_LOCATION"]

    print(f"Bootloader activated. Fetching script from: {script_location}")
    ai_generated_logic = load_script_from_s3(script_location)

    print("--------------------------------------------------")
    print("Executing AI-generated PySpark transformation logic")
    print("--------------------------------------------------")

    exec_namespace: dict[str, Any] = {
        "__name__": "__main__",
        "input_path": input_path,
        "output_path": output_path,
        "spark": spark,
        "glueContext": glue_context,
    }

    try:
        exec(ai_generated_logic, exec_namespace)
    except Exception as execution_error:
        print(f"AI execution failure: {execution_error}")
        raise

    print("--------------------------------------------------")
    print("Workload succeeded. Committing Glue job bookmark.")
    print("--------------------------------------------------")
    job.commit()


if __name__ == "__main__":
    main()
