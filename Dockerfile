FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    WALRECLAIM_DB=/data/walreclaim.sqlite \
    WALRECLAIM_EXPORTS=/data/exports \
    WALRECLAIM_DRILLS=/data/drills \
    WALRECLAIM_HOST=0.0.0.0 \
    WALRECLAIM_PORT=8080

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY walreclaim ./walreclaim

RUN useradd --create-home --uid 10001 app \
    && mkdir -p /data/exports /data/drills \
    && chown -R app:app /data /app
USER app

VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=20s --timeout=3s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).status == 200 else 1)"

CMD ["python", "-m", "walreclaim"]
