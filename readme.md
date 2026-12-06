# Automated Batch Video Conversion & Scheduled Cleanup Pipeline

An end-to-end web application and background automation pipeline that converts batches of videos (MP4, MOV, WebM) into a standardised H.264/AAC MP4 format, tracks job progress in real time, and automatically cleans up expired files and records on a schedule.

Built as a solo project (Python, React, Docker, FFmpeg, AWS) to replace repetitive manual file conversion and manual storage housekeeping with a reliable, queue-driven workflow.

---

## 1. The Problem It Solved

Converting batches of videos with mixed formats, sizes and resolutions one by one is slow, error-prone and ties up the user's computer or browser. Leaving temporary input and output files in cloud storage afterwards also creates ongoing manual clean-up work and unnecessary storage costs.

This tool automates the full lifecycle—from validated batch upload and parallel background conversion to automatic expiry and clean-up—while keeping job status and errors clearly visible to the user.

---

## 2. How It Works

![System architecture](docs/a3-vendor-neutral-modern.drawio.png)

1. **Validated batch upload:** Users sign in and select up to 30 videos. Both the web UI and API validate file type (`MP4`, `MOV`, `WebM`), size (up to 100 MiB), duration (up to 120 s) and filename rules before issuing time-limited presigned S3 upload policies.
2. **Queued background processing:** Submitted jobs are recorded in DynamoDB and queued in Amazon SQS. Containerised Docker/FFmpeg workers on EC2 claim jobs using DynamoDB leases so work runs in parallel and interrupted jobs can recover safely.
3. **Live tracking & CSV export:** The React UI polls job states (`Ready to submit`, `Queued`, `Converting`, `Completed`, `Failed`) and lets users export their job list as a CSV file.
4. **Scheduled self-healing & clean-up:** Two EventBridge scheduled Lambda jobs run automatically:
   - **Enqueue repair:** Scans for jobs whose upload succeeded but queue publication did not complete, and retries them.
   - **Expired file clean-up:** Removes all S3 object versions and delete markers two hours after completion, waits for cache expiry, and marks the DynamoDB record for automatic TTL deletion.

### User Interface

| Batch upload & input rules | Live queue & status tracking |
| :---: | :---: |
| ![Batch upload UI](docs/figure-01a-batch-selection.png) | ![Job tracking UI](docs/figure-01b-queued-converting.png) |

---

## 3. What I Built

- **Frontend (`frontend/`):** React + Vite single-page app handling sign-in, client-side validation, bounded concurrent uploads (2 at a time), batch submission, status polling and CSV export.
- **Serverless API & Auth (`backend/auth/`, `backend/api/`):** Python AWS Lambda handlers for Cognito sign-in, job creation, presigned S3 uploads, job submission and result retrieval.
- **Background Worker (`worker/`):** Containerised Python + FFmpeg worker (`Dockerfile`, `worker.py`, `transcode.py`, `worker.service`) with job leasing, explicit input-error handling and structured logging.
- **Scheduled Automation (`backend/enqueue/`, `backend/cleanup/`):** Scheduled enqueue reconciliation and a clean-up Lambda with a `dry-run` preview mode, versioned S3 deletion and cache-expiry safety checks.
- **Automated Tests (`backend/cleanup/tests/test_cleanup.py`):** 30 local Python `unittest` cases using mocked AWS services so safety rules can be verified offline with zero cloud side effects.

---

## 4. How I Checked It Worked

### A. Automated Unit & Safety Tests (30 Local Tests)

Before letting the scheduled clean-up script delete real files, I wrote **30 unit tests** in [`backend/cleanup/tests/test_cleanup.py`](backend/cleanup/tests/test_cleanup.py) with mocked S3, DynamoDB and CloudFront clients. They verify that:

- `dry-run` mode previews actions and makes **zero writes or deletions**.
- Active (`UPLOADING`, `QUEUED`, `PROCESSING`) or non-expired jobs are **never deleted**.
- Only target job prefixes (`inputs/<jobId>/`, `outputs/<jobId>/`) are removed while unrelated files (`Frontend/`, other jobs) remain untouched.
- Unsafe job IDs, unexpected S3 prefixes and missing/invalid timestamps are rejected.
- Partial S3 deletion errors do not falsely mark clean-up complete, and one failed job does not block other jobs.

Run all 30 tests locally (no AWS credentials required):

```bash
python -m unittest discover -s backend/cleanup/tests -v
```

### B. End-to-End Batch Processing Test (18 / 18 Succeeded)

In a live batch test of 18 valid videos, all **18 jobs succeeded on their first attempt (`attempts = 1`)** across 3 auto-scaled EC2 workers in **4 minutes 33 seconds** (273 s, excluding upload time):

![18-job batch timeline](docs/2026-10-30-batch-0918-timeline.png)

### C. Input Validation, Auth & Scheduled Clean-Up Verification

| Check | What was tested | Observed result |
| --- | --- | --- |
| Auth & upload guardrails | Unauthenticated API call; expired or tampered S3 upload policy | Rejected (`UNAUTHORIZED` / S3 policy rejection) |
| Bad input isolation | Videos exceeding 120 s (`VIDEO_TOO_LONG`) and invalid dimensions (`INVALID_DIMENSIONS`) | Flagged as explicit failures without disrupting valid jobs in the same batch |
| Scheduled clean-up | `dry-run` preview followed by live scheduled runs after 2-hour expiry | Deleted S3 versions, waited for cache expiry, marked TTL complete with zero errors, and confirmed empty storage afterwards |

![Scheduled cleanup CloudWatch logs](docs/figure-05a-cleanup-timeline.png)

---

## 5. Practical Troubleshooting & Design Trade-Offs

- **Diagnosing upload failures cleanly:** After moving the frontend behind CloudFront, uploads appeared interrupted. Checking browser network logs isolated an S3 CORS preflight configuration issue rather than a worker/FFmpeg bug, which was resolved by updating S3 CORS rules.
- **Working safely within permission limits:** The deployment IAM role restricted `cloudfront:CreateInvalidation`. Instead of skipping clean-up or deleting database records prematurely, I built a TTL fallback mode that deletes S3 versions first, records a 360-second cache-expiry wait window, and only marks records eligible for DynamoDB TTL removal once that window passes.
- **Balancing idle cost vs. burst speed:** Running 1 baseline worker keeps idle cost low while CloudWatch 1-minute CPU and SQS queue-depth alarms scale out to 3 workers during bursts (scaling back to 1 after sustained inactivity).

---

## 6. Repository Structure

```text
├── backend/
│   ├── auth/                   # Cognito login Lambda
│   ├── api/                    # Job creation, upload signing, submission & status API
│   ├── enqueue/                # Scheduled enqueue repair Lambda
│   └── cleanup/
│       ├── lambda_function.py  # Scheduled expiry & S3/DynamoDB cleanup Lambda
│       └── tests/
│           └── test_cleanup.py # 30 local offline unit tests
├── worker/                     # Docker + FFmpeg worker and systemd service template
├── frontend/                   # React + Vite batch upload & job tracking UI
└── docs/                       # Architecture diagram, UI screenshots & test evidence
```

### Local Frontend Preview

```bash
cd frontend
cp .env.example .env.local
# Update VITE_API_BASE_URL in .env.local if pointing to a deployed API
npm install
npm run dev
```

*(Note: All cloud resource identifiers and API URLs in this repository have been replaced with placeholders.)*