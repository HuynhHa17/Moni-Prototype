FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MONI_ML_PORT=8082 \
    MONI_ML_STORE=/data/series.sqlite

RUN groupadd --system --gid 10002 moniml \
    && useradd --system --uid 10002 --gid 10002 --no-create-home moniml \
    && mkdir /data \
    && chown moniml:moniml /data

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py ./
COPY collectors ./collectors
COPY eval ./eval
COPY models ./models
COPY storage ./storage

USER moniml
EXPOSE 8082

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8082/health', timeout=4)"]

CMD ["python", "app.py"]
