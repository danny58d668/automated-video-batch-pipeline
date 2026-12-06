import hashlib
import json
import os
import re
import time

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.config import Config


JOB_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")
MIN_REMAINING_MS = 20000
CACHE_EXPIRY_MARGIN_SECONDS = 60
FAILED_RETENTION_SECONDS = 7200


def now():
    return int(time.time())


def log(event, **fields):
    print(json.dumps({"timestamp": now(), "event": event, **fields}), flush=True)


class TimeBudgetLow(Exception):
    pass


def check_time(context):
    if context and context.get_remaining_time_in_millis() < MIN_REMAINING_MS:
        raise TimeBudgetLow()


def required(name):
    value = os.getenv(name, "").strip()
    if not value or "<" in value or ">" in value:
        raise ValueError(f"Configure {name} before deploying this function.")
    return value


def cleanup_expiry(job):
    if job.get("status") == "SUCCEEDED":
        value, retention = job.get("resultExpiresAt"), 0
    elif job.get("status") == "FAILED":
        # Existing failed jobs have finishedAt but no resultExpiresAt.
        value, retention = job.get("finishedAt"), FAILED_RETENTION_SECONDS
    else:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
        return value + retention
    return None


def due(job, timestamp):
    expiry = cleanup_expiry(job)
    return (expiry is not None and expiry <= timestamp
            and "cleanupCompletedAt" not in job)


class Cleaner:
    def __init__(self, table, s3, cloudfront, bucket, distribution, dry_run=True,
                 cache_mode="invalidate", cdn_max_ttl=None):
        if cache_mode not in {"invalidate", "ttl"}:
            raise ValueError("CACHE_CLEANUP_MODE must be invalidate or ttl")
        if cache_mode == "ttl" and (type(cdn_max_ttl) is not int or not 1 <= cdn_max_ttl <= 86400):
            raise ValueError("TTL mode requires CDN_MAX_TTL_SECONDS between 1 and 86400")
        self.table = table
        self.s3 = s3
        self.cloudfront = cloudfront
        self.bucket = bucket
        self.distribution = distribution
        self.dry_run = dry_run
        self.cache_mode = cache_mode
        self.cdn_max_ttl = cdn_max_ttl

    def get_job(self, job_id):
        job = self.table.get_item(Key={"jobId": job_id}, ConsistentRead=True).get("Item", {})
        # DynamoDB resource returns numbers as Decimal; compare without converting
        # arbitrary strings or accepting a missing/zero expiry as a deletion date.
        from decimal import Decimal
        for field in ("resultExpiresAt", "finishedAt"):
            value = job.get(field)
            if isinstance(value, Decimal) and value.is_finite():
                job[field] = int(value) if value == int(value) else None
        return job

    def mark(self, job, context, **fields):
        check_time(context)
        names = {"#status": "status"}
        deadline_field = "finishedAt" if job["status"] == "FAILED" else "resultExpiresAt"
        values = {":status": job["status"], ":expiry": job[deadline_field]}
        assignments = []
        for index, (name, value) in enumerate(fields.items()):
            names[f"#f{index}"] = name
            values[f":v{index}"] = value
            assignments.append(f"#f{index} = :v{index}")
        # Do not recreate a deleted job or mark a job whose deadline has changed.
        condition = ("attribute_exists(jobId) AND #status = :status AND "
                     f"{deadline_field} = :expiry")
        if "generation" in job:
            condition += " AND generation = :generation"
            values[":generation"] = job["generation"]
        self.table.update_item(
            Key={"jobId": job["jobId"]},
            UpdateExpression="SET " + ", ".join(assignments),
            ConditionExpression=condition,
            ExpressionAttributeNames=names,
            ExpressionAttributeValues=values,
        )
        job.update(fields)

    def version_page(self, prefix, context, **markers):
        check_time(context)
        page = self.s3.list_object_versions(
            Bucket=self.bucket, Prefix=prefix, MaxKeys=1000, **markers)
        objects = []
        for item in page.get("Versions", []) + page.get("DeleteMarkers", []):
            key, version = item.get("Key"), item.get("VersionId")
            if not isinstance(key, str) or not key.startswith(prefix) or not version:
                raise ValueError("Unsafe or incomplete S3 version listing")
            objects.append({"Key": key, "VersionId": version})
        return page, objects

    def preview_prefix(self, prefix, context):
        count, markers = 0, {}
        while True:
            page, objects = self.version_page(prefix, context, **markers)
            count += len(objects)
            if not page.get("IsTruncated"):
                return count
            markers = {"KeyMarker": page["NextKeyMarker"],
                       "VersionIdMarker": page["NextVersionIdMarker"]}

    def delete_prefix(self, prefix, context):
        count = 0
        while True:
            # Re-list the first page after deleting it. This also verifies that
            # no versions remain, without paging with a now-deleted key marker.
            page, objects = self.version_page(prefix, context)
            if not objects:
                if page.get("IsTruncated"):
                    raise RuntimeError("Unexpected empty, truncated S3 listing")
                return count
            for start in range(0, len(objects), 1000):
                check_time(context)
                batch = objects[start:start + 1000]
                response = self.s3.delete_objects(
                    Bucket=self.bucket, Delete={"Objects": batch, "Quiet": True})
                # HTTP 200 can still contain failed individual deletes.
                if response.get("Errors"):
                    codes = sorted({error.get("Code", "Unknown") for error in response["Errors"]})
                    log("cleanup_delete_failed", prefix=prefix, errorCodes=codes)
                    raise RuntimeError("S3 partial deletion failure: " + ",".join(codes))
                count += len(batch)

    def wait_for_cache_expiry(self, job, context):
        # Explicit opt-in only: the operator must verify this freshness bound
        # through the cache policy, or bounded Cache-Control on every result.
        # This is a timed wait, not an invalidation or stale-serving check.
        timestamp = now()
        if "cacheExpiryStartedAt" not in job:
            # Start a fresh wait even if an earlier invalidation attempt deleted
            # the files long ago. Do not infer the cache policy from that date.
            self.mark(job, context, cacheExpiryStartedAt=timestamp,
                      cacheExpiryWaitUntil=timestamp + self.cdn_max_ttl + CACHE_EXPIRY_MARGIN_SECONDS)
        started = int(job["cacheExpiryStartedAt"])
        deadline = max(int(job["cacheExpiryWaitUntil"]),
                       started + self.cdn_max_ttl + CACHE_EXPIRY_MARGIN_SECONDS)
        if deadline != job["cacheExpiryWaitUntil"]:
            self.mark(job, context, cacheExpiryWaitUntil=deadline)
        if timestamp < deadline:
            log("cleanup_cache_expiry_waiting", jobId=job["jobId"], waitUntil=deadline)
            return "pendingCacheExpiry"
        self.mark(job, context, cleanupCompletedAt=timestamp, cleanupCacheMode="ttl")
        log("cleanup_completed", jobId=job["jobId"], cacheMode="ttl", waitedUntil=deadline)
        return "completed"

    def clean_job(self, job_id, context):
        if not isinstance(job_id, str) or not JOB_ID.fullmatch(job_id):
            raise ValueError("Invalid jobId; refusing to construct deletion prefixes")
        check_time(context)
        job = self.get_job(job_id)
        if not due(job, now()):
            return "skipped"
        expiry = cleanup_expiry(job)
        # Prefixes are constructed from a validated ID, never from event paths.
        prefixes = [f"inputs/{job_id}/", f"outputs/{job_id}/"]
        if self.dry_run:
            counts = {prefix: self.preview_prefix(prefix, context) for prefix in prefixes}
            log("cleanup_dry_run", jobId=job_id, status=job["status"], cleanupExpiresAt=expiry,
                resultExpiresAt=job.get("resultExpiresAt"),
                versionsAndDeleteMarkers=counts, cacheMode=self.cache_mode,
                invalidationPath=f"/outputs/{job_id}/*" if self.cache_mode == "invalidate" else None)
            return "previewed"

        if "filesDeletedAt" not in job:
            count = sum(self.delete_prefix(prefix, context) for prefix in prefixes)
            self.mark(job, context, filesDeletedAt=now())
            log("cleanup_files_deleted", jobId=job_id, deletedVersionsAndMarkers=count)

        if self.cache_mode == "ttl":
            return self.wait_for_cache_expiry(job, context)

        if "cleanupInvalidationId" in job:
            distribution = job["cleanupDistributionId"]
            check_time(context)
            invalidation = self.cloudfront.get_invalidation(
                DistributionId=distribution, Id=job["cleanupInvalidationId"])["Invalidation"]
        else:
            # Same caller reference and path make retries safe if CloudFront
            # accepted the request but the DynamoDB update failed afterwards.
            identity = f"{self.bucket}|{job_id}|{job.get('generation', 1)}|{expiry}"
            caller = "a3-cleanup-" + hashlib.sha256(identity.encode()).hexdigest()
            check_time(context)
            invalidation = self.cloudfront.create_invalidation(
                DistributionId=self.distribution,
                InvalidationBatch={"CallerReference": caller,
                                   "Paths": {"Quantity": 1, "Items": [f"/outputs/{job_id}/*"]}},
            )["Invalidation"]
            self.mark(job, context, cleanupInvalidationId=invalidation["Id"],
                      cleanupDistributionId=self.distribution)
            log("cleanup_invalidation_requested", jobId=job_id, invalidationId=invalidation["Id"])

        if invalidation["Status"] == "Completed":
            self.mark(job, context, cleanupCompletedAt=now())
            log("cleanup_completed", jobId=job_id, invalidationId=invalidation["Id"])
            return "completed"
        return "pendingInvalidation"

    def run(self, event, context):
        if not isinstance(event, dict) or set(event) - {"jobId"}:
            raise ValueError('Use {} or {"jobId": "an-existing-job-id"}; no expiry overrides are supported.')
        summary = {"dryRun": self.dry_run, "scanned": 0, "skipped": 0,
                   "previewed": 0, "completed": 0, "pendingInvalidation": 0, "pendingCacheExpiry": 0,
                   "errors": 0, "deferred": False}

        def process(job_id):
            try:
                summary[self.clean_job(job_id, context)] += 1
            except TimeBudgetLow:
                raise
            except Exception as exc:
                summary["errors"] += 1
                # Keep the failed operation and AWS explanation for permission
                # troubleshooting, without logging full SDK responses or events.
                error = getattr(exc, "response", {}).get("Error", {})
                code = error.get("Code", type(exc).__name__)
                log("cleanup_job_failed", jobId=job_id, code=code,
                    operation=getattr(exc, "operation_name", None),
                    message=error.get("Message", "")[:1500])

        try:
            if "jobId" in event:
                if not isinstance(event["jobId"], str) or not JOB_ID.fullmatch(event["jobId"]):
                    raise ValueError("Invalid jobId")
                process(event["jobId"])
            else:
                cursor = None
                # FilterExpression reduces returned records, not scan read cost.
                # An empty filtered page can still have a LastEvaluatedKey.
                while True:
                    check_time(context)
                    timestamp = now()
                    succeeded = (Attr("status").eq("SUCCEEDED")
                                 & Attr("resultExpiresAt").gt(0)
                                 & Attr("resultExpiresAt").lte(timestamp))
                    failed = (Attr("status").eq("FAILED")
                              & Attr("finishedAt").gt(0)
                              & Attr("finishedAt").lte(timestamp - FAILED_RETENTION_SECONDS))
                    args = {"Limit": 50, "ProjectionExpression": "jobId",
                            "FilterExpression": ((succeeded | failed)
                                                 & Attr("cleanupCompletedAt").not_exists())}
                    if cursor:
                        args["ExclusiveStartKey"] = cursor
                    page = self.table.scan(**args)
                    summary["scanned"] += page.get("ScannedCount", 0)
                    for job in page.get("Items", []):
                        process(job["jobId"])
                    cursor = page.get("LastEvaluatedKey")
                    if not cursor:
                        break
        except TimeBudgetLow:
            summary["deferred"] = True
        log("cleanup_summary", **summary)
        if summary["errors"]:
            raise RuntimeError(f"Cleanup failed for {summary['errors']} job(s); inspect cleanup_job_failed logs.")
        return summary


_cleaner = None


def lambda_handler(event, context):
    global _cleaner
    if _cleaner is None:
        dry_run = os.getenv("DRY_RUN", "true").strip().lower()
        if dry_run not in {"true", "false"}:
            raise ValueError("DRY_RUN must be true or false")
        cache_mode = os.getenv("CACHE_CLEANUP_MODE", "invalidate").strip().lower()
        if cache_mode not in {"invalidate", "ttl"}:
            raise ValueError("CACHE_CLEANUP_MODE must be invalidate or ttl")
        cdn_max_ttl = int(required("CDN_MAX_TTL_SECONDS")) if cache_mode == "ttl" else None
        if cache_mode == "ttl" and not 1 <= cdn_max_ttl <= 86400:
            raise ValueError("CDN_MAX_TTL_SECONDS must be between 1 and 86400")
        sdk = Config(connect_timeout=3, read_timeout=5,
                     retries={"mode": "standard", "total_max_attempts": 2})
        region = os.getenv("AWS_REGION", "ap-southeast-2")
        _cleaner = Cleaner(
            boto3.resource("dynamodb", region_name=region, config=sdk).Table(required("JOBS_TABLE")),
            boto3.client("s3", region_name=region, config=sdk),
            boto3.client("cloudfront", config=sdk) if cache_mode == "invalidate" else None,
            required("MEDIA_BUCKET"),
            required("CLOUDFRONT_DISTRIBUTION_ID") if cache_mode == "invalidate" else None,
            dry_run == "true", cache_mode=cache_mode, cdn_max_ttl=cdn_max_ttl)
    return _cleaner.run(event, context)
