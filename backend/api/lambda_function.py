import re

from botocore.exceptions import BotoCoreError, ClientError

from common import (ApiError, authenticated_owner, aws_error, body_json, header,
                    log, response, services)
from jobs import create_job, get_job, get_result, submit_job


ROUTES = {
    "POST /v1/a3/jobs": "create",
    "POST /v1/a3/jobs/{jobId}/submit": "submit",
    "GET /v1/a3/jobs/{jobId}": "get",
    "GET /v1/a3/jobs/{jobId}/result": "result",
}


def route(event):
    key = event.get("routeKey")
    if key in ROUTES:
        return ROUTES[key], (event.get("pathParameters") or {}).get("jobId")
    method = ((event.get("requestContext") or {}).get("http") or {}).get("method") or event.get("httpMethod")
    path = event.get("rawPath") or event.get("path") or ""
    stage = (event.get("requestContext") or {}).get("stage")
    # Strip a stage only when it precedes the complete /v1/a3 route prefix.
    if stage and stage != "$default" and path.startswith(f"/{stage}/v1/a3/"):
        path = path[len(stage) + 1:]
    path = path.rstrip("/")
    if method == "POST" and path == "/v1/a3/jobs":
        return "create", None
    match = re.fullmatch(r"/v1/a3/jobs/([A-Za-z0-9_-]{1,128})(?:/(submit|result))?", path)
    if match:
        job_id, action = match.groups()
        if method == "GET" and action is None:
            return "get", job_id
        if method == "GET" and action == "result":
            return "result", job_id
        if method == "POST" and action == "submit":
            return "submit", job_id
    raise ApiError(404, "ROUTE_NOT_FOUND", "Route not found.")


def lambda_handler(event, context):
    cfg = None
    request_id = getattr(context, "aws_request_id", "unknown")
    try:
        cfg = services().cfg
        origin = header(event, "origin")
        if origin and origin not in cfg.origins:
            raise ApiError(403, "ORIGIN_NOT_ALLOWED", "This browser origin is not allowed.")
        method = ((event.get("requestContext") or {}).get("http") or {}).get("method") or event.get("httpMethod")
        if method == "OPTIONS":
            return response(204, None, event, cfg)
        owner = authenticated_owner(event, cfg)
        action, job_id = route(event)
        if action == "create":
            status, payload = create_job(owner, body_json(event), event)
        elif action == "submit":
            status, payload = submit_job(job_id, owner, body_json(event))
        elif action == "get":
            status, payload = get_job(job_id, owner)
        else:
            status, payload = get_result(job_id, owner)
        return response(status, payload, event, cfg)
    except ApiError as exc:
        return response(exc.status, {"error": {"code": exc.code, "message": str(exc)},
                                     "requestId": request_id}, event, cfg)
    except (ClientError, BotoCoreError) as exc:
        # Never log request headers, presigned forms, signed URLs or JWTs.
        code = aws_error(exc) if isinstance(exc, ClientError) else type(exc).__name__
        log("api_dependency_error", requestId=request_id, code=code,
            operation=getattr(exc, "operation_name", "unknown"))
        return response(503, {"error": {"code": "SERVICE_UNAVAILABLE", "message": "Retry this request shortly."},
                              "requestId": request_id}, event, cfg)
    except Exception as exc:
        log("api_error", requestId=request_id, exceptionType=type(exc).__name__)
        return response(500, {"error": {"code": "INTERNAL_ERROR", "message": "The request could not be completed."},
                              "requestId": request_id}, event, cfg)
