FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg build-essential ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir kurigram tgcrypto \
    && (pip install --no-cache-dir pyrospeed==0.2.1 || echo "pyrospeed skipped (optional)")
COPY memirbot.py .
CMD ["python", "memirbot.py"]
