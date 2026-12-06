import json
import os
import time

import boto3
from botocore.config import Config


def now():
    return int(time.time())


def log(event, **fields):
    print(json.dumps({"timestamp": now(), "event": event, **fields}), flush=True)


def aws_error(exc):
    return exc.response.get("Error", {}).get("Code", type(exc).__name__)


def required(name):
    value = os.getenv(name, "").strip()
    if not value or "<" in value or ">" in value:
        raise ValueError(f"Configure {name} before deploying this function.")
    return value


class Settings:
    def __init__(self):
        self.region = os.getenv("AWS_REGION", "ap-southeast-2")
        if self.region != "ap-southeast-2":
            raise ValueError("Use ap-southeast-2 for this course configuration.")
        self.table = required("JOBS_TABLE")
        self.queue = required("SQS_QUEUE_URL")


class Services:
    def __init__(self):
        self.cfg = Settings()
        sdk = Config(connect_timeout=3, read_timeout=5,
                     retries={"mode": "standard", "total_max_attempts": 2})
        # Follow the practice examples: explicit client and DynamoDB Table.
        self.sqs = boto3.client("sqs", region_name=self.cfg.region, config=sdk)
        dynamodb = boto3.resource("dynamodb", region_name=self.cfg.region, config=sdk)
        self.table = dynamodb.Table(self.cfg.table)


_services = None


def services():
    global _services
    if _services is None:
        _services = Services()
    return _services
