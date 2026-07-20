FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
        curl \
    && rm -rf /var/lib/apt/lists/*

COPY producer/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY shared/ ./shared/
COPY producer/ ./producer/
COPY dashboard/ ./dashboard/

EXPOSE 8001

CMD ["uvicorn", "dashboard.main:app", "--host", "0.0.0.0", "--port", "8001"]
