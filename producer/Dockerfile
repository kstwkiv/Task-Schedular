FROM python:3.11-slim

# Prevents Python from writing .pyc files and enables unbuffered stdout/stderr
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install OS-level dependencies for asyncpg (libpq-dev not needed with asyncpg,
# but we keep build-essential for potential C extension wheels)
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
        curl \
    && rm -rf /var/lib/apt/lists/*

# Copy and install Python dependencies first (layer caching)
COPY producer/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source
COPY shared/ ./shared/
COPY producer/ ./producer/

# Expose FastAPI default port
EXPOSE 8000

CMD ["uvicorn", "producer.main:app", "--host", "0.0.0.0", "--port", "8000"]
