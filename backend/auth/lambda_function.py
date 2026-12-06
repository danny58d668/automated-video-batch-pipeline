import base64
import hashlib
import hmac
import json
import os

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError


_client = None


class AuthError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status = status
        self.code = code


def required(name):
    value = os.getenv(name, "").strip()
    if not value or "<" in value or ">" in value:
        raise ValueError(f"Configure {name} before deploying this function.")
    return value


def header(event, name):
    return next((value for key, value in (event.get("headers") or {}).items()
                 if key.lower() == name.lower()), None)


def response(status, payload, event, origins):
    headers = {"Content-Type": "application/json", "Cache-Control": "no-store"}
    if header(event, "origin") in origins:
        headers.update({
            "Access-Control-Allow-Origin": header(event, "origin"),
            "Access-Control-Allow-Headers": "content-type",
            "Access-Control-Allow-Methods": "POST,OPTIONS",
            "Vary": "Origin",
        })
    if status == 405:
        headers["Allow"] = "POST, OPTIONS"
    return {"statusCode": status, "headers": headers,
            "body": "" if payload is None else json.dumps(payload)}


def credentials(event):
    raw = event.get("body")
    if not isinstance(raw, str) or len(raw) > 8192:
        raise AuthError(400, "INVALID_REQUEST", "Send username and password as JSON.")
    try:
        if event.get("isBase64Encoded"):
            raw = base64.b64decode(raw, validate=True).decode("utf-8")
        data = json.loads(raw)
    except (ValueError, UnicodeError):
        raise AuthError(400, "INVALID_REQUEST", "Send a valid JSON object.")
    if not isinstance(data, dict) or set(data) != {"username", "password"}:
        raise AuthError(400, "INVALID_REQUEST", "Only username and password are accepted.")
    username, password = data["username"], data["password"]
    if (not isinstance(username, str) or not 1 <= len(username) <= 128
            or username != username.strip()
            or not isinstance(password, str) or not 1 <= len(password) <= 256):
        raise AuthError(400, "INVALID_REQUEST", "Provide a valid username and password.")
    return username, password


def cognito_client():
    global _client
    if _client is None:
        _client = boto3.client(
            "cognito-idp", region_name=os.getenv("AWS_REGION", "ap-southeast-2"),
            config=Config(connect_timeout=3, read_timeout=5,
                          retries={"mode": "standard", "total_max_attempts": 2}),
        )
    return _client


def lambda_handler(event, context):
    origins = []
    request_id = getattr(context, "aws_request_id", "unknown")
    try:
        origins = [value.strip() for value in required("ALLOWED_ORIGINS").split(",")]
        if any(not value or value == "*" for value in origins):
            raise ValueError("Configure exact ALLOWED_ORIGINS values.")
        origin = header(event, "origin")
        if origin and origin not in origins:
            raise AuthError(403, "ORIGIN_NOT_ALLOWED", "This browser origin is not allowed.")
        method = (((event.get("requestContext") or {}).get("http") or {}).get("method")
                  or event.get("httpMethod"))
        if method == "OPTIONS":
            return response(204, None, event, origins)
        if method != "POST":
            raise AuthError(405, "METHOD_NOT_ALLOWED", "Use POST to sign in.")
        username, password = credentials(event)
        client_id = required("COGNITO_CLIENT_ID")
        client_secret = required("COGNITO_CLIENT_SECRET")
        # Practical 4.31: the confidential app client authenticates on the server.
        secret_hash = base64.b64encode(hmac.new(
            client_secret.encode("utf-8"), (username + client_id).encode("utf-8"),
            hashlib.sha256,
        ).digest()).decode("ascii")
        result = cognito_client().initiate_auth(
            ClientId=client_id, AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": username, "PASSWORD": password,
                            "SECRET_HASH": secret_hash},
        )
        auth = result.get("AuthenticationResult")
        if not auth or not auth.get("AccessToken"):
            raise AuthError(409, "ADDITIONAL_AUTH_REQUIRED",
                            "Complete any password-change or MFA requirement before using this login page.")
        return response(200, {"accessToken": auth["AccessToken"],
                              "expiresIn": int(auth["ExpiresIn"]),
                              "tokenType": "Bearer"}, event, origins)
    except AuthError as exc:
        status, code, message = exc.status, exc.code, str(exc)
    except ClientError as exc:
        aws_code = exc.response.get("Error", {}).get("Code", "AWS_ERROR")
        # Never log the event, username, password, secret hash or returned tokens.
        print(json.dumps({"event": "auth_dependency_error", "requestId": request_id,
                          "code": aws_code}), flush=True)
        if aws_code in {"NotAuthorizedException", "UserNotFoundException"}:
            status, code, message = 401, "UNAUTHORIZED", "The username or password is incorrect."
        elif aws_code == "UserNotConfirmedException":
            status, code, message = 403, "CONFIRMATION_REQUIRED", "Confirm your account before signing in."
        elif aws_code == "PasswordResetRequiredException":
            status, code, message = 403, "PASSWORD_RESET_REQUIRED", "Reset your password before signing in."
        elif aws_code in {"TooManyRequestsException", "LimitExceededException"}:
            status, code, message = 429, "AUTH_RATE_LIMITED", "Wait before trying to sign in again."
        else:
            status, code, message = 503, "AUTH_UNAVAILABLE", "Sign-in is temporarily unavailable."
    except BotoCoreError as exc:
        print(json.dumps({"event": "auth_dependency_error", "requestId": request_id,
                          "code": type(exc).__name__}), flush=True)
        status, code, message = 503, "AUTH_UNAVAILABLE", "Sign-in is temporarily unavailable."
    except Exception as exc:
        print(json.dumps({"event": "auth_error", "requestId": request_id,
                          "exceptionType": type(exc).__name__}), flush=True)
        status, code, message = 500, "INTERNAL_ERROR", "Sign-in could not be completed."
    return response(status, {"error": {"code": code, "message": message},
                             "requestId": request_id}, event, origins)
