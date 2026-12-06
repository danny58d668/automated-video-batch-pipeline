FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 worker \
    && mkdir -p /app /work/jobs \
    && chown -R worker:worker /work

COPY requirements.txt /app/requirements.txt
RUN python -m pip install --no-cache-dir -r /app/requirements.txt
COPY transcode.py worker.py entrypoint.sh /app/
RUN chmod 0755 /app/entrypoint.sh

USER 10001:10001
WORKDIR /work
ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["--help"]
