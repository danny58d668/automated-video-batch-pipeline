import argparse
from decimal import Decimal
import json
import os
from pathlib import Path, PurePosixPath
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid

import boto3
from botocore.config import Config as SDKConfig
from botocore.exceptions import ClientError

from transcode import MAX_INPUT_BYTES, SUPPORTED_EXTENSIONS, find_binary

PROFILE = "h264-720p-v1"
TERMINAL = {"SUCCEEDED", "FAILED", "EXPIRED"}
PERMANENT_MEDIA_ERRORS = {
    "UNSUPPORTED_EXTENSION", "UNSUPPORTED_FORMAT", "INVALID_FILE_SIZE",
    "INVALID_DIMENSIONS", "VIDEO_TOO_LONG", "NO_VIDEO", "UNKNOWN_DURATION", "INVALID_MEDIA",
}


def now() -> int:
    return int(time.time())


def log(event: str, **fields) -> None:
    print(json.dumps({"timestamp": now(), "event": event, **fields}, default=str), flush=True)


def error_code(exc: Exception) -> str:
    if isinstance(exc, ClientError):
        return exc.response.get("Error", {}).get("Code", "AWS_ERROR")
    return type(exc).__name__


def required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value or "<" in value or ">" in value:
        raise ValueError(f"Set {name} to a real resource value.")
    return value


def integer(name: str, default: int, minimum: int = 1) -> int:
    value = int(os.environ.get(name, str(default)))
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}.")
    return value


# Configuration is read when main() starts, before creating AWS clients.
class Settings:
    def __init__(self):
        self.region = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "ap-southeast-2"))
        self.bucket = required("MEDIA_BUCKET")
        self.queue = required("SQS_QUEUE_URL")
        self.table = required("JOBS_TABLE")
        self.heartbeat = integer("HEARTBEAT_SECONDS", 30)
        self.lease = integer("LEASE_SECONDS", 120)
        self.visibility = integer("VISIBILITY_TIMEOUT_SECONDS", 180)
        self.retry_delay = integer("RETRY_DELAY_SECONDS", 30)
        self.max_attempts = integer("MAX_ATTEMPTS", 3)
        self.timeout = integer("TRANSCODE_TIMEOUT_SECONDS", 600)
        self.retention = integer("RESULT_RETENTION_SECONDS", 7200)
        self.work_dir = Path(os.getenv("WORK_DIR", "/work/jobs")).resolve()
        self.asg = os.getenv("ASG_NAME", "").strip()
        self.instance_id = os.getenv("EC2_INSTANCE_ID", "").strip()

        if self.region != "ap-southeast-2":
            raise ValueError("This course configuration requires ap-southeast-2.")
        if self.lease < self.heartbeat * 3 or self.visibility < self.lease:
            raise ValueError("Require LEASE_SECONDS >= 3 * HEARTBEAT_SECONDS and visibility >= lease.")
        if max(self.visibility, self.retry_delay) > 43200:
            raise ValueError("SQS visibility values cannot exceed 43200 seconds.")


class JobError(Exception):
    def __init__(self, code: str, message: str, permanent: bool = False):
        super().__init__(message)
        self.code, self.permanent = code, permanent


class LeaseLost(Exception):
    pass


class Stopping(Exception):
    pass


def instance_id_from_imds() -> str:
    # Fixed link-local endpoint, IMDSv2, no ambient HTTP proxies.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    endpoint = "http://169.254.169.254/latest/"
    request = urllib.request.Request(endpoint + "api/token", method="PUT",
                                     headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"})
    with opener.open(request, timeout=3) as response:
        token = response.read(4096).decode()
    request = urllib.request.Request(endpoint + "meta-data/instance-id",
                                     headers={"X-aws-ec2-metadata-token": token})
    with opener.open(request, timeout=3) as response:
        identity = response.read(128).decode().strip()
    if not re.fullmatch(r"i-[0-9a-f]+", identity):
        raise ValueError("IMDS did not return a valid instance ID.")
    return identity


class Heartbeat:
    def __init__(self, worker: "Worker", job: dict, receipt: str):
        self.worker, self.job, self.receipt = worker, job, receipt
        self.done = threading.Event()
        self.lost = threading.Event()
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self._run, name="lease-heartbeat", daemon=True)

    def check(self) -> None:
        if self.worker.stop.is_set():
            raise Stopping()
        if self.lost.is_set():
            raise LeaseLost()

    def _renew(self) -> None:
        self.worker.sqs_client.change_message_visibility(
            QueueUrl=self.worker.cfg.queue, ReceiptHandle=self.receipt,
            VisibilityTimeout=self.worker.cfg.visibility,
        )
        values = self.worker.owner_values(self.job)
        values[":until"] = now() + self.worker.cfg.lease
        self.worker.table.update_item(
            Key={"jobId": self.job["jobId"]},
            UpdateExpression="SET leaseUntil = :until, updatedAt = :now",
            ConditionExpression=self.worker.owner_condition,
            ExpressionAttributeNames={"#status": "status"}, ExpressionAttributeValues=values,
        )

    def _run(self) -> None:
        while not self.done.wait(self.worker.cfg.heartbeat):
            with self.lock:
                if self.done.is_set():
                    return
                try:
                    self._renew()
                except Exception as exc:
                    self.lost.set()
                    log("lease_lost", jobId=self.job["jobId"], code=error_code(exc))
                    return

    def __enter__(self) -> "Heartbeat":
        self._renew()
        self.thread.start()
        return self

    def __exit__(self, *args) -> None:
        self.done.set()
        self.thread.join()


class Worker:
    owner_condition = "#status = :processing AND attemptId = :attempt AND generation = :generation AND leaseUntil > :now"

    def __init__(self, cfg: Settings, stop: threading.Event):
        self.cfg, self.stop = cfg, stop
        self.ffmpeg = find_binary(os.environ.get("FFMPEG_BIN", "ffmpeg"))
        self.ffprobe = find_binary(os.environ.get("FFPROBE_BIN", "ffprobe"))
        cfg.work_dir.mkdir(parents=True, exist_ok=True)
        sdk = SDKConfig(connect_timeout=5, read_timeout=30, retries={"mode": "standard", "total_max_attempts": 2})
        # Practical 1.34: create an S3 client. EC2 supplies role credentials.
        self.s3_client = boto3.client("s3", region_name=cfg.region, config=sdk)
        self.sqs_client = boto3.client("sqs", region_name=cfg.region, config=sdk)

        # Practical 2.33: use a DynamoDB Table with ordinary Python dictionaries.
        dynamodb = boto3.resource("dynamodb", region_name=cfg.region, config=sdk)
        self.table = dynamodb.Table(cfg.table)

        # Optional: protect a busy instance when it belongs to an Auto Scaling Group.
        self.scaling = None
        if cfg.asg:
            self.scaling = boto3.client("autoscaling", region_name=cfg.region, config=sdk)
        self.instance_id = cfg.instance_id or (instance_id_from_imds() if cfg.asg else "standalone")
        self.worker_id = f"{self.instance_id}/{uuid.uuid4().hex[:12]}"
        self.protected = False

    def protection(self, enabled: bool) -> None:
        if self.scaling is not None:
            self.scaling.set_instance_protection(
                AutoScalingGroupName=self.cfg.asg, InstanceIds=[self.instance_id],
                ProtectedFromScaleIn=enabled,
            )
            self.protected = enabled

    def release_protection(self) -> None:
        if self.protected:
            try:
                self.protection(False)
            except Exception as exc:
                log("protection_release_failed", instanceId=self.instance_id, code=error_code(exc))

    @staticmethod
    def owner_values(job: dict) -> dict:
        return {":processing": "PROCESSING", ":attempt": job["attemptId"],
                ":generation": job["generation"], ":now": now()}

    def delete_message(self, receipt: str, job_id: str) -> None:
        self.sqs_client.delete_message(QueueUrl=self.cfg.queue, ReceiptHandle=receipt)
        log("message_acknowledged", jobId=job_id)

    def claim(self, job_id: str, generation: int, receipt: str) -> dict | None:
        job = self.table.get_item(Key={"jobId": job_id}, ConsistentRead=True).get("Item")
        if job is None:
            raise JobError("JOB_NOT_FOUND", "No task record exists; leave message for retry or DLQ.")
        recorded_generation = int(job.get("generation", 0))
        if recorded_generation > generation:
            self.delete_message(receipt, job_id)
            log("stale_generation", jobId=job_id)
            return None
        if recorded_generation != generation:
            raise JobError("GENERATION_MISMATCH", "Message and job generation differ.")
        if job.get("status") in TERMINAL:
            self.delete_message(receipt, job_id)
            log("duplicate_terminal", jobId=job_id, status=job["status"])
            return None
        if job.get("status") == "PROCESSING" and int(job.get("leaseUntil", 0)) >= now():
            self.sqs_client.change_message_visibility(
                QueueUrl=self.cfg.queue, ReceiptHandle=receipt,
                VisibilityTimeout=min(self.cfg.visibility, max(5, int(job["leaseUntil"]) - now() + 1)),
            )
            log("duplicate_busy", jobId=job_id)
            return None
        timestamp = now()
        try:
            response = self.table.update_item(
                Key={"jobId": job_id},
                UpdateExpression=("SET #status = :processing, attemptId = :attempt, workerId = :worker, "
                                  "leaseUntil = :until, startedAt = :now, updatedAt = :now, "
                                  "firstStartedAt = if_not_exists(firstStartedAt, :now), "
                                  "attempts = if_not_exists(attempts, :zero) + :one"),
                ConditionExpression=("attribute_exists(jobId) AND generation = :generation AND "
                                     "(#status = :queued OR (#status = :processing AND leaseUntil < :now))"),
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues={
                    ":processing": "PROCESSING", ":queued": "QUEUED", ":attempt": uuid.uuid4().hex,
                    ":worker": self.worker_id, ":until": timestamp + self.cfg.lease,
                    ":now": timestamp, ":generation": generation, ":zero": 0, ":one": 1,
                }, ReturnValues="ALL_NEW",
            )
            return response["Attributes"]
        except ClientError as exc:
            if error_code(exc) == "ConditionalCheckFailedException":
                log("claim_not_acquired", jobId=job_id)
                return None
            raise

    def download_file(self, job: dict, directory: Path, heartbeat: Heartbeat) -> Path:
        key, version = job.get("inputKey"), job.get("inputVersionId")
        if not isinstance(key, str) or not key.startswith(f"inputs/{job['jobId']}/"):
            raise JobError("INVALID_INPUT_KEY", "Input must be in inputs/{jobId}/.", True)
        suffix = PurePosixPath(key).suffix.lower()
        if suffix not in SUPPORTED_EXTENSIONS:
            raise JobError("UNSUPPORTED_EXTENSION", "Input must be MP4, MOV or WebM.", True)
        if not isinstance(version, str) or not version or version == "null":
            raise JobError("INPUT_VERSION_REQUIRED", "A fixed S3 object version is required.", True)
        response = self.s3_client.get_object(Bucket=self.cfg.bucket, Key=key, VersionId=version)
        body = response["Body"]
        local = directory / ("input" + suffix)
        try:
            size = int(response["ContentLength"])
            if not 0 < size <= MAX_INPUT_BYTES:
                raise JobError("INVALID_FILE_SIZE", "Input must be nonempty and at most 100 MiB.", True)
            count = 0
            with local.open("xb") as destination:
                while True:
                    heartbeat.check()
                    chunk = body.read(1024 * 1024)
                    if not chunk:
                        break
                    count += len(chunk)
                    if count > MAX_INPUT_BYTES:
                        raise JobError("INVALID_FILE_SIZE", "Input exceeds 100 MiB.", True)
                    destination.write(chunk)
            if count != size:
                raise JobError("INCOMPLETE_DOWNLOAD", "Downloaded length differs from S3 metadata.")
            return local
        finally:
            body.close()

    @staticmethod
    def terminate_group(process: subprocess.Popen) -> None:
        # The worker is Linux-only, and its child converter gets a new session.
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()

    def transcode_file(self, source: Path, target: Path, heartbeat: Heartbeat) -> dict:
        command = [sys.executable, str(Path(__file__).with_name("transcode.py")),
                   "--input", str(source), "--output", str(target),
                   "--timeout", str(self.cfg.timeout), "--ffmpeg-bin", self.ffmpeg,
                   "--ffprobe-bin", self.ffprobe]
        with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
            process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=stdout,
                                       stderr=stderr, start_new_session=True)
            started = time.monotonic()
            try:
                while process.poll() is None:
                    heartbeat.check()
                    if time.monotonic() - started > self.cfg.timeout + 90:
                        raise JobError("PROCESS_TIMEOUT", "Converter exceeded its total time budget.")
                    time.sleep(0.25)
                heartbeat.check()
                if process.returncode != 0:
                    stderr.seek(0)
                    failure = stderr.read(16384).decode("utf-8", errors="replace")
                    payload = {}
                    for line in failure.splitlines():
                        try:
                            candidate = json.loads(line)
                            if isinstance(candidate, dict) and candidate.get("status") == "FAILED":
                                payload = candidate
                        except ValueError:
                            continue
                    code = str(payload.get("code", "TRANSCODE_FAILED"))
                    raise JobError(code, str(payload.get("message", "Converter process failed."))[:400],
                                   code in PERMANENT_MEDIA_ERRORS)
                stdout.seek(0)
                result = json.loads(stdout.read(65536))
                if result.get("status") != "SUCCEEDED":
                    raise JobError("INVALID_RESULT", "Converter did not report success.")
                return result
            finally:
                self.terminate_group(process)

    def save_result(self, job: dict, heartbeat: Heartbeat, output_key: str, version: str, result: dict) -> None:
        # Use Decimal for DynamoDB, and do not expose local filesystem paths.
        summary = {key: value for key, value in result.items() if key not in {"input", "output", "status"}}
        summary = json.loads(json.dumps(summary), parse_float=Decimal)
        with heartbeat.lock:
            heartbeat.check()
            values = self.owner_values(job)
            values.update({":success": "SUCCEEDED", ":key": output_key, ":version": version,
                           ":result": summary, ":bytes": result["output_bytes"],
                           ":expires": now() + self.cfg.retention})
            self.table.update_item(
                Key={"jobId": job["jobId"]},
                UpdateExpression=("SET #status = :success, outputKey = :key, outputVersionId = :version, "
                                  "#result = :result, outputBytes = :bytes, finishedAt = :now, updatedAt = :now, "
                                  "resultExpiresAt = :expires REMOVE leaseUntil, errorCode, safeErrorMessage"),
                ConditionExpression=self.owner_condition,
                ExpressionAttributeNames={"#status": "status", "#result": "result"},
                ExpressionAttributeValues=values,
            )
            heartbeat.done.set()

    def fail(self, job: dict, heartbeat: Heartbeat, exc: Exception) -> bool:
        permanent = isinstance(exc, JobError) and exc.permanent
        terminal = permanent or int(job["attempts"]) >= self.cfg.max_attempts
        code = exc.code if isinstance(exc, JobError) else error_code(exc)
        message = str(exc)[:400] if isinstance(exc, JobError) else "Cloud or worker operation failed; see worker logs."
        with heartbeat.lock:
            if heartbeat.lost.is_set():
                raise LeaseLost()
            values = self.owner_values(job)
            values.update({":next": "FAILED" if terminal else "QUEUED", ":code": code, ":message": message})
            self.table.update_item(
                Key={"jobId": job["jobId"]},
                UpdateExpression=("SET #status = :next, updatedAt = :now, errorCode = :code, "
                                  "safeErrorMessage = :message" + (", finishedAt = :now" if terminal else "") +
                                  " REMOVE leaseUntil"),
                ConditionExpression=self.owner_condition,
                ExpressionAttributeNames={"#status": "status"}, ExpressionAttributeValues=values,
            )
            heartbeat.done.set()
        log("job_failed" if terminal else "job_retry", jobId=job["jobId"], attemptId=job["attemptId"], code=code)
        return terminal

    def process_file(self, job, heartbeat):
        """Practical 5.34 processing step, implemented here with real video conversion."""
        job_id = job["jobId"]
        if int(job["attempts"]) > self.cfg.max_attempts:
            raise JobError("ATTEMPT_LIMIT", "Previous interrupted attempts exhausted the processing budget.", True)
        if job.get("profile") != PROFILE:
            raise JobError("INVALID_PROFILE", f"Only {PROFILE} is supported.", True)
        if job.get("schemaVersion") != 1:
            raise JobError("INVALID_JOB_SCHEMA", "Job record requires schemaVersion=1.", True)
        with tempfile.TemporaryDirectory(prefix="job-", dir=self.cfg.work_dir) as directory:
            # 1. Download the exact S3 input version recorded for this job.
            source = self.download_file(job, Path(directory), heartbeat)
            target = Path(directory) / "result.mp4"
            # 2. Run the existing local FFmpeg converter.
            result = self.transcode_file(source, target, heartbeat)
            heartbeat.check()
            if target.stat().st_size > 512 * 1024 * 1024:
                raise JobError("OUTPUT_TOO_LARGE", "Output exceeds this worker's 512 MiB upload limit.", True)
            output_key = f"outputs/{job_id}/{job['attemptId']}/result.mp4"
            # 3. Upload the output using S3 put_object, as in Practical 1.34.
            with target.open("rb") as body:
                uploaded = self.s3_client.put_object(
                    Bucket=self.cfg.bucket, Key=output_key, Body=body,
                    ContentType="video/mp4", CacheControl="public, max-age=300",
                    Metadata={"job-id": job_id, "attempt-id": job["attemptId"]},
                )
            heartbeat.check()
            # 4. Store success before process_message deletes the SQS message.
            self.save_result(job, heartbeat, output_key, uploaded.get("VersionId", ""), result)
        log("job_succeeded", jobId=job_id, attemptId=job["attemptId"], outputKey=output_key,
            elapsedSeconds=result["elapsed_seconds"], outputBytes=result["output_bytes"])

    def process_message(self, message):
        # Read the JSON message, then claim its existing DynamoDB job record.
        receipt = message["ReceiptHandle"]
        # Malformed messages are deliberately not acknowledged: SQS redrives them.
        payload = json.loads(message["Body"])
        if not isinstance(payload, dict) or type(payload.get("schemaVersion")) is not int or payload["schemaVersion"] != 1:
            raise ValueError("Expected message schemaVersion=1.")
        job_id, generation = payload.get("jobId"), payload.get("generation")
        if not isinstance(job_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", job_id):
            raise ValueError("Invalid jobId.")
        if type(generation) is not int or generation < 1:
            raise ValueError("generation must be a positive integer.")
        self.protection(True)
        try:
            job = self.claim(job_id, generation, receipt)
            if job is None:
                return True
            log("job_claimed", jobId=job_id, attemptId=job["attemptId"], workerId=self.worker_id,
                attempts=job["attempts"], messageId=message.get("MessageId"))
            with Heartbeat(self, job, receipt) as heartbeat:
                try:
                    self.process_file(job, heartbeat)
                except (LeaseLost, Stopping):
                    # Keep the message. A new worker can recover after the lease expires.
                    raise
                except Exception as exc:
                    terminal = self.fail(job, heartbeat, exc)
                    if terminal:
                        self.delete_message(receipt, job_id)
                    else:
                        self.sqs_client.change_message_visibility(QueueUrl=self.cfg.queue, ReceiptHandle=receipt,
                                                           VisibilityTimeout=self.cfg.retry_delay)
                    return False
            # Success is durably stored before acknowledgement. If this fails, the
            # next delivery observes SUCCEEDED and only acknowledges the message.
            self.delete_message(receipt, job_id)
            return True
        finally:
            self.release_protection()

    def run(self, once: bool) -> int:
        # One worker per EC2 instance: release stale protection after a process restart.
        self.protection(False)
        log("worker_ready", workerId=self.worker_id, region=self.cfg.region,
            queue=self.cfg.queue, table=self.cfg.table, asg=self.cfg.asg or None)
        try:
            while not self.stop.is_set():
                try:
                    # Practical 5.31: EC2 polls SQS; it receives no Lambda event.
                    response = self.sqs_client.receive_message(
                        QueueUrl=self.cfg.queue, MaxNumberOfMessages=1, WaitTimeSeconds=20,
                        VisibilityTimeout=self.cfg.visibility,
                    )
                    if self.stop.is_set():
                        break
                    messages = response.get("Messages", [])
                    if not messages:
                        if once:
                            log("queue_empty")
                            return 0
                        continue
                    ok = self.process_message(messages[0])
                    if once:
                        return 0 if ok else 1
                except Stopping:
                    break
                except Exception as exc:
                    log("message_deferred", code=error_code(exc))
                    if once:
                        return 1
                    self.stop.wait(5)
        finally:
            self.release_protection()
            log("worker_stopped", workerId=self.worker_id)
        return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="SQS/S3/DynamoDB worker for Linux Docker on EC2.")
    parser.add_argument("--once", action="store_true", help="Perform one long poll and handle at most one message.")
    args = parser.parse_args()
    if os.name != "posix":
        parser.error("Run queue mode inside the Linux Docker image; local transcode.py still supports Windows.")
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    try:
        return Worker(Settings(), stop).run(args.once)
    except Exception as exc:
        log("startup_failed", code=error_code(exc), message=str(exc)[:400])
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
