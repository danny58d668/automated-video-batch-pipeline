import base64
from decimal import Decimal
import json
import os
import re
import time
from urllib.parse import urlsplit

import boto3
from botocore.config import Config


PROFILE = "h264-720p-v1"
MAX_INPUT_BYTES = 100 * 1024 * 1024
MEDIA_TYPES = {".mp4": "video/mp4", ".mov": "video/quicktime", ".webm": "video/webm"}
JOB_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


class ApiError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status = status
        self.code = code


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
        self.bucket = required("MEDIA_BUCKET")
        self.table = required("JOBS_TABLE")
        self.queue = required("SQS_QUEUE_URL")
        self.pool = required("COGNITO_USER_POOL_ID")
        self.client = required("COGNITO_CLIENT_ID")
        self.issuer = f"https://cognito-idp.{self.region}.amazonaws.com/{self.pool}"
        self.origins = [value.strip() for value in required("ALLOWED_ORIGINS").split(",")]
        if any(not value or value == "*" or "<" in value or ">" in value for value in self.origins):
            raise ValueError("ALLOWED_ORIGINS must list actual origins without wildcards.")
        self.upload_seconds = 600
        self.upload_deadline = 1800
        self.download_seconds = 300
        self.result_base = os.getenv("RESULT_BASE_URL", "").rstrip("/")
        if self.result_base:
            address = urlsplit(self.result_base)
            if (address.scheme != "https" or not address.hostname or address.username
                    or address.password or address.path or address.query or address.fragment
                    or "<" in self.result_base or ">" in self.result_base):
                raise ValueError("RESULT_BASE_URL must be a real HTTPS origin without a path.")
            if os.getenv("ALLOW_PUBLIC_CDN_RESULTS", "false").lower() != "true":
                raise ValueError("Public CDN results require ALLOW_PUBLIC_CDN_RESULTS=true.")


# Like the practice examples, use explicit clients and a DynamoDB Table.
# Create them on the first invocation, then reuse them in the warm Lambda.
class Services:
    def __init__(self):
        self.cfg = Settings()
        sdk = Config(connect_timeout=3, read_timeout=5,
                     retries={"mode": "standard", "total_max_attempts": 2})
        # S3 POST signing needs the S3-specific SigV4 signer.
        s3_config = sdk.merge(Config(signature_version="s3v4"))
        self.s3 = boto3.client("s3", region_name=self.cfg.region, config=s3_config)
        self.sqs = boto3.client("sqs", region_name=self.cfg.region, config=sdk)
        dynamodb = boto3.resource("dynamodb", region_name=self.cfg.region, config=sdk)
        self.table = dynamodb.Table(self.cfg.table)


_services = None


def services():
    global _services
    if _services is None:
        _services = Services()
    return _services


def header(event, name):
    for key, value in (event.get("headers") or {}).items():
        if key.lower() == name.lower():
            return value
    return None


def authenticated_owner(event, cfg):
    # API Gateway must verify the JWT signature, issuer, audience and expiry.
    # Never decode an unverified Authorization header as an authentication fallback.
    authorizer = (event.get("requestContext") or {}).get("authorizer") or {}
    claims = (authorizer.get("jwt") or {}).get("claims") or authorizer.get("claims") or {}
    owner = claims.get("sub")
    token_use = claims.get("token_use")
    audience = claims.get("aud") if token_use == "id" else claims.get("client_id")
    if not isinstance(audience, list):
        audience = [audience]
    try:
        valid_expiry = int(claims.get("exp", 0)) > now()
    except (TypeError, ValueError, OverflowError):
        valid_expiry = False
    if (not isinstance(owner, str) or not 1 <= len(owner) <= 128
            or claims.get("iss") != cfg.issuer or cfg.client not in audience
            or token_use not in {"id", "access"} or not valid_expiry):
        raise ApiError(401, "UNAUTHORIZED", "A valid Cognito login is required.")
    return owner


def body_json(event):
    raw = event.get("body")
    if raw in (None, ""):
        return {}
    if not isinstance(raw, str) or len(raw) > 24000:
        raise ApiError(400, "INVALID_BODY", "Send a small JSON object, not the video file.")
    try:
        if event.get("isBase64Encoded"):
            raw = base64.b64decode(raw, validate=True).decode("utf-8")
        if len(raw.encode("utf-8")) > 16384:
            raise ValueError("Body too large")
        result = json.loads(raw)
        if not isinstance(result, dict):
            raise ValueError("Not an object")
    except (ValueError, UnicodeError):
        raise ApiError(400, "INVALID_BODY", "The body must be a JSON object.")
    return result


def json_number(value):
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def response(status, payload, event, cfg=None):
    headers = {"Content-Type": "application/json", "Cache-Control": "no-store", "Vary": "Origin"}
    origin = header(event, "origin")
    if cfg and origin in cfg.origins:
        headers.update({
            "Access-Control-Allow-Origin": origin,
            "Access-Control-Allow-Headers": "authorization,content-type,idempotency-key",
            "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        })
    return {"statusCode": status, "headers": headers,
            "body": "" if status == 204 else json.dumps(payload, default=json_number)}