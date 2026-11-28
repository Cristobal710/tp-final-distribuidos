FROM python:3.12-alpine

WORKDIR /app

COPY nodes/image_downloader/requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

ENV PYTHONUNBUFFERED=1 \
    HEARTBEAT_PORT=9000 \
    IMAGE_DOWNLOADER_ID=0 \
    IMAGE_DOWNLOADER_AMOUNT=1 \
    RABBITMQ_HOST=rabbitmq \
    IMAGES_QUEUE=imagenes \
    CONTROL_EXCHANGE=control_image_downloader \
    RESULTS_QUEUE_PREFIX=resultados \
    Q2_CACHE_REQUEST_QUEUE=q2_cache_requests \
    Q2_RESULT_MARKER_EXCHANGE=q2_result_markers \
    HTTP_CONNECT_TIMEOUT_SECONDS=10 \
    HTTP_READ_IDLE_TIMEOUT_SECONDS=30 \
    DOWNLOAD_INTERVAL_SECONDS=0 \
    IMAGE_TRANSFER_PORT=9100 \
    IMAGE_TRANSFER_IDLE_SECONDS=30 \
    CACHE_RPC_TIMEOUT_SECONDS=5 \
    IMAGE_CHUNK_BYTES=65536 \
    DATA_DIR=/data \
    MAX_PENDING_BATCHES=2 \
    PUBLISHER_IDLE_SECONDS=30

COPY common ./common
COPY nodes/image_downloader .

ENTRYPOINT ["python3", "main.py"]
