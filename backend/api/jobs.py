import hashlib
import json
from pathlib import PurePosixPath
import re
from urllib.parse import quote
import uuid

from botocore.exceptions import ClientError

from common import (ApiError, JOB_ID, MAX_INPUT_BYTES, MEDIA_TYPES, PROFILE,
                    aws_error, header, log, now, services)
from queueing import send_pending


def owned_job(job_id, owner):
    if not isinstance(job_id, str) or not JOB_ID.fullmatch(job_id):
        raise ApiError(404, "NOT_FOUND", "Task not found.")
    job = services().table.get_item(Key={"jobId": job_id}, ConsistentRead=True).get("Item")
    # Use the same response for missing tasks and another user's tasks.
    if not job or job.get("ownerId") != owner:
        raise ApiError(404, "NOT_FOUND", "Task not found.")
    return job


def effective_status(job):
    status = job.get("status")
    if status == "UPLOADING" and int(job.get("uploadExpiresAt", 0)) <= now():
        return "EXPIRED"
    if status == "SUCCEEDED" and int(job.get("resultExpiresAt", 0)) <= now():
        return "EXPIRED"
    return status


def public_job(job):
    fields = ("jobId", "profile", "originalFilename", "inputBytes", "outputBytes", "attempts",
              "createdAt", "updatedAt", "queuedAt", "startedAt", "finishedAt",
              "uploadExpiresAt", "resultExpiresAt")
    result = {key: job[key] for key in fields if key in job}
    result["status"] = effective_status(job)
    result["enqueuePending"] = bool(job.get("enqueuePending") and result["status"] == "QUEUED")
    if result["status"] == "SUCCEEDED":
        result["result"] = job.get("result", {})
    if result["status"] == "FAILED":
        result["error"] = {"code": job.get("errorCode", "PROCESSING_FAILED"),
                           "message": job.get("safeErrorMessage", "Video processing failed.")}
    return result


def upload_form(job):
    cloud = services()
    remaining = int(job["uploadExpiresAt"]) - now()
    if remaining <= 0:
        raise ApiError(410, "UPLOAD_EXPIRED", "Create a new task to upload this video.")
    expires = min(cloud.cfg.upload_seconds, remaining)
    size = int(job["inputBytes"])
    form = cloud.s3.generate_presigned_post(
        Bucket=cloud.cfg.bucket,
        Key=job["inputKey"],
        Fields={"Content-Type": job["contentType"], "success_action_status": "201"},
        Conditions=[{"Content-Type": job["contentType"]}, {"success_action_status": "201"},
                    ["content-length-range", size, size]],
        ExpiresIn=expires,
    )
    return {"method": "POST", "url": form["url"], "fields": form["fields"],
            "expiresAt": now() + expires, "fileField": "file"}


def create_job(owner, body, event):
    if set(body) - {"filename", "sizeBytes", "contentType"}:
        raise ApiError(400, "INVALID_FIELDS", "Only filename, sizeBytes and contentType are accepted.")
    filename = body.get("filename")
    size = body.get("sizeBytes")
    if (not isinstance(filename, str) or not 1 <= len(filename) <= 128
            or filename != filename.strip() or any(ord(char) < 32 for char in filename)
            or "/" in filename or "\\" in filename):
        raise ApiError(400, "INVALID_FILENAME", "Use a filename without directory components.")
    suffix = PurePosixPath(filename).suffix.lower()
    if suffix not in MEDIA_TYPES:
        raise ApiError(400, "UNSUPPORTED_EXTENSION", "Upload MP4, MOV or WebM.")
    if type(size) is not int or not 0 < size <= MAX_INPUT_BYTES:
        raise ApiError(400, "INVALID_FILE_SIZE", "sizeBytes must be an integer from 1 to 104857600.")
    media_type = body.get("contentType", MEDIA_TYPES[suffix])
    if media_type != MEDIA_TYPES[suffix]:
        raise ApiError(400, "INVALID_CONTENT_TYPE", f"Use {MEDIA_TYPES[suffix]} for this extension.")

    # Optional request deduplication without a second table. Bind the key to the
    # authenticated owner and reject reuse with a different file description.
    request_key = header(event, "idempotency-key")
    if request_key is not None and (not isinstance(request_key, str)
                                   or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", request_key)):
        raise ApiError(400, "INVALID_IDEMPOTENCY_KEY", "Use 1-80 letters, digits, underscores or hyphens.")
    job_id = (hashlib.sha256(f"{owner}\0{request_key}".encode()).hexdigest()
              if request_key else uuid.uuid4().hex)
    fingerprint = hashlib.sha256(json.dumps([filename, size, media_type]).encode()).hexdigest()
    timestamp = now()
    cloud = services()
    job = {"jobId": job_id, "ownerId": owner, "schemaVersion": 1, "generation": 1,
           "profile": PROFILE, "status": "UPLOADING", "attempts": 0, "enqueuePending": False,
           "originalFilename": filename, "contentType": media_type, "inputBytes": size,
           "inputKey": f"inputs/{job_id}/source{suffix}", "requestFingerprint": fingerprint,
           "createdAt": timestamp, "updatedAt": timestamp,
           "uploadExpiresAt": timestamp + cloud.cfg.upload_deadline}
    created = True
    try:
        cloud.table.put_item(Item=job, ConditionExpression="attribute_not_exists(jobId)")
    except ClientError as exc:
        if aws_error(exc) != "ConditionalCheckFailedException":
            raise
        job = owned_job(job_id, owner)
        if job.get("requestFingerprint") != fingerprint:
            raise ApiError(409, "IDEMPOTENCY_CONFLICT", "Use a new idempotency key for a different file.")
        created = False
    if effective_status(job) == "EXPIRED":
        raise ApiError(410, "TASK_EXPIRED", "Create a new task with a new idempotency key.")
    payload = public_job(job)
    if job["status"] == "UPLOADING":
        payload["upload"] = upload_form(job)
    log("api_task_created" if created else "api_create_replayed", jobId=job_id)
    return (201 if created else 200), payload


def submit_job(job_id, owner, body):
    if body:
        raise ApiError(400, "INVALID_FIELDS", "Submit uses the stored task; send an empty JSON object.")
    cloud = services()
    job = owned_job(job_id, owner)
    if effective_status(job) == "EXPIRED":
        raise ApiError(410, "TASK_EXPIRED", "This task has expired.")

    if job["status"] == "UPLOADING":
        try:
            metadata = cloud.s3.head_object(Bucket=cloud.cfg.bucket, Key=job["inputKey"])
        except ClientError as exc:
            if aws_error(exc) in {"404", "403", "NoSuchKey", "NotFound", "AccessDenied"}:
                log("input_not_available", jobId=job_id, code=aws_error(exc))
                raise ApiError(409, "INPUT_NOT_READY", "The uploaded input is not available. Check the upload and permissions.")
            raise
        actual_size = int(metadata["ContentLength"])
        if actual_size != int(job["inputBytes"]) or not 0 < actual_size <= MAX_INPUT_BYTES:
            raise ApiError(400, "INPUT_SIZE_MISMATCH", "The uploaded size does not match the task.")
        if metadata.get("ContentType") != job["contentType"]:
            raise ApiError(400, "INPUT_TYPE_MISMATCH", "The uploaded Content-Type does not match the task.")
        version = metadata.get("VersionId")
        if (not isinstance(version, str) or not version or version == "null"
                or version != version.strip() or "<" in version or ">" in version):
            raise ApiError(409, "VERSIONING_REQUIRED", "Enable S3 versioning and upload the file again.")
        timestamp = now()
        try:
            updated = cloud.table.update_item(
                Key={"jobId": job_id},
                UpdateExpression=("SET #status = :queued, inputVersionId = :version, inputBytes = :bytes, "
                                  "enqueuePending = :yes, queuedAt = :now, updatedAt = :now"),
                ConditionExpression=("ownerId = :owner AND #status = :uploading AND "
                                     "generation = :generation AND uploadExpiresAt > :now"),
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues={":queued": "QUEUED", ":uploading": "UPLOADING",
                    ":version": version, ":bytes": actual_size, ":yes": True, ":now": timestamp,
                    ":owner": owner, ":generation": job["generation"]},
                ReturnValues="ALL_NEW",
            )
            job = updated["Attributes"]
        except ClientError as exc:
            if aws_error(exc) != "ConditionalCheckFailedException":
                raise
            # A concurrent submit may already have pinned a different upload
            # version. Reuse that decision rather than replacing it.
            job = owned_job(job_id, owner)
            if effective_status(job) == "EXPIRED":
                raise ApiError(410, "TASK_EXPIRED", "This task has expired.")
            if job["status"] == "UPLOADING":
                raise ApiError(409, "STATE_CHANGED", "Refresh the task before submitting again.")

    if job["status"] == "QUEUED" and job.get("enqueuePending"):
        send_pending(job_id, job["generation"])
    job = owned_job(job_id, owner)
    return (202 if job["status"] in {"QUEUED", "PROCESSING"} else 200), public_job(job)


def get_job(job_id, owner):
    return 200, public_job(owned_job(job_id, owner))


def get_result(job_id, owner):
    cloud = services()
    job = owned_job(job_id, owner)
    status = effective_status(job)
    if status == "EXPIRED":
        raise ApiError(410, "RESULT_EXPIRED", "This task or result has expired.")
    if status != "SUCCEEDED":
        raise ApiError(409, "RESULT_NOT_READY", "The task has no completed result.")
    key = job.get("outputKey", "")
    if not re.fullmatch(rf"outputs/{re.escape(job_id)}/[0-9a-f]{{32}}/result\.mp4", key):
        raise ApiError(503, "RESULT_UNAVAILABLE", "The result is temporarily unavailable.")
    expires = min(cloud.cfg.download_seconds, int(job["resultExpiresAt"]) - now())
    if expires <= 0:
        raise ApiError(410, "RESULT_EXPIRED", "This result has expired.")
    if cloud.cfg.result_base:
        return 200, {"jobId": job_id, "url": cloud.cfg.result_base + "/" + quote(key, safe="/"),
                     "delivery": "cloudfront-public", "publiclyAccessible": True,
                     "resultExpiresAt": job["resultExpiresAt"], "urlExpiresAt": None}

    # Each processing attempt writes to a unique result key. Like Practical 1.34,
    # sign GetObject for that key's current version using the existing role.
    url = cloud.s3.generate_presigned_url(
        "get_object", Params={"Bucket": cloud.cfg.bucket, "Key": key},
        ExpiresIn=expires,
    )
    return 200, {"jobId": job_id, "url": url, "delivery": "s3-presigned",
                 "publiclyAccessible": False, "resultExpiresAt": job["resultExpiresAt"],
                 "urlExpiresAt": now() + expires}
