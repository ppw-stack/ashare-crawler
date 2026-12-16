FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Shanghai \
    ASHARE_DATA_DIR=/app/data \
    ASHARE_DUCKDB_PATH=/app/data/ashare.duckdb \
    ASHARE_PARQUET_DIR=/app/data/parquet \
    ASHARE_API_HOST=0.0.0.0 \
    ASHARE_API_PORT=8000

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src

RUN pip install --no-cache-dir . && mkdir -p /app/data

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/health')" || exit 1

CMD ["uvicorn", "ashare_crawler.api.app:app", "--host", "0.0.0.0", "--port", "8000"]
