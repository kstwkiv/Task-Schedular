FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Install both producer and worker deps (worker imports producer models)
COPY producer/requirements.txt ./producer_requirements.txt
COPY worker/requirements.txt ./worker_requirements.txt
RUN pip install --no-cache-dir -r producer_requirements.txt -r worker_requirements.txt

COPY shared/ ./shared/
COPY producer/ ./producer/
COPY worker/ ./worker/

CMD ["python", "-m", "worker.worker"]
