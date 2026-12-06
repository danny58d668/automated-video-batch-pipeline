import json

from boto3.dynamodb.conditions import Attr
from botocore.exceptions import BotoCoreError, ClientError

from common import aws_error, log, now, services


def send_pending(job_id, generation):
    cloud = services()
    job = cloud.table.get_item(Key={"jobId": job_id}, ConsistentRead=True).get("Item")
    if (not job or job.get("generation") != generation or job.get("status") != "QUEUED"
            or not job.get("enqueuePending")):
        return False
    try:
        cloud.sqs.send_message(
            QueueUrl=cloud.cfg.queue,
            MessageBody=json.dumps({"schemaVersion": 1, "jobId": job_id, "generation": int(generation)}),
        )
    except (ClientError, BotoCoreError) as exc:
        log("enqueue_deferred", jobId=job_id,
            code=aws_error(exc) if isinstance(exc, ClientError) else type(exc).__name__)
        return False

    # The worker may already be PROCESSING or SUCCEEDED. Only clear the marker;
    # never overwrite its status. A failure here can cause a safe duplicate send.
    try:
        cloud.table.update_item(
            Key={"jobId": job_id},
            UpdateExpression="SET enqueuePending = :no, enqueuedAt = :now",
            ConditionExpression="generation = :generation AND enqueuePending = :yes",
            ExpressionAttributeValues={":generation": generation, ":yes": True, ":no": False, ":now": now()},
        )
    except (ClientError, BotoCoreError) as exc:
        code = aws_error(exc) if isinstance(exc, ClientError) else type(exc).__name__
        log("enqueue_marker_not_cleared", jobId=job_id, code=code)
    log("job_enqueued", jobId=job_id, generation=int(generation))
    return True


def reconcile_handler(event, context):
    """Deploy this entry point as a separate Lambda, scheduled every minute."""
    cloud = services()
    cursor = None
    scanned = sent = 0
    while True:
        arguments = {
            "Limit": 50,
            "FilterExpression": Attr("enqueuePending").eq(True) & Attr("status").eq("QUEUED"),
        }
        if cursor:
            arguments["ExclusiveStartKey"] = cursor
        page = cloud.table.scan(**arguments)
        scanned += page.get("ScannedCount", 0)
        for job in page.get("Items", []):
            if context and context.get_remaining_time_in_millis() < 5000:
                # Fail so the scheduler records the incomplete invocation.
                # Already delivered messages remain safe under worker deduplication.
                raise RuntimeError("Enqueue reconciliation needs more execution time or an indexed outbox.")
            if send_pending(job["jobId"], job["generation"]):
                sent += 1
        cursor = page.get("LastEvaluatedKey")
        if not cursor:
            break
        if context and context.get_remaining_time_in_millis() < 5000:
            raise RuntimeError("Enqueue scan incomplete; increase execution time or use an indexed outbox.")
    log("enqueue_reconciled", scanned=scanned, sent=sent)
    return {"scanned": scanned, "sent": sent}
