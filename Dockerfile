FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
USER nobody

# Cloud Run Job: no port to listen on. Arguments are appended, e.g. --backfill.
ENTRYPOINT ["python", "main.py"]
