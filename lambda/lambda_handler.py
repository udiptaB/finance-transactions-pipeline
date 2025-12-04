import os
import json
import logging
import boto3

LOGGER = logging.getLogger()
LOGGER.setLevel(logging.INFO)

glue = boto3.client("glue")
GLUE_JOB_NAME = os.environ.get("GLUE_JOB_NAME")  # e.g. "fraud_analysis_job"

def lambda_handler(event, context):
    """
    Lambda to start a Glue job for each S3 object created.
    Expects S3 event records in event['Records'].
    Passes the discovered S3 path as --S3_INPUT_PATH to the Glue job.
    """
    LOGGER.info("Event received: %s", json.dumps(event))

    started = []
    records = event.get("Records", [])
    for rec in records:
        # simple extraction — assumes standard S3 event structure
        bucket = rec["s3"]["bucket"]["name"]
        key = rec["s3"]["object"]["key"]
        s3_path = f"s3://{bucket}/{key}"
        try:
            resp = glue.start_job_run(
                JobName=GLUE_JOB_NAME,
                Arguments={"--S3_INPUT_PATH": s3_path}
            )
            run_id = resp.get("JobRunId")
            LOGGER.info("Started Glue job %s for %s, runId=%s", GLUE_JOB_NAME, s3_path, run_id)
            started.append({"s3": s3_path, "runId": run_id})
        except Exception as e:
            LOGGER.error("Failed to start Glue job for %s: %s", s3_path, str(e))

    return {"started": started}
