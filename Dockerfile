# ── Build stage: install dependencies ────────────────────────────────────── #
FROM python:3.11-slim AS builder

WORKDIR /build

# System deps only needed at build time
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt


# ── Final stage: lean runtime image ──────────────────────────────────────── #
FROM python:3.11-slim

WORKDIR /app

# Copy installed packages from builder
COPY --from=builder /install /usr/local

# Copy application source
COPY config.py database.py downloader.py bot.py ./

# Temp directory for downloads (Railway ephemeral fs)
RUN mkdir -p /tmp/terabox_bot

# Unbuffered output so Railway log stream is live
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TEMP_DIR=/tmp/terabox_bot

CMD ["python", "-u", "bot.py"]
