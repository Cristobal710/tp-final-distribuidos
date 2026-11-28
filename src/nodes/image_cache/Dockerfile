FROM python:3.12-alpine

WORKDIR /app
COPY nodes/image_cache/requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

ENV PYTHONUNBUFFERED=1 \
    IMAGE_CACHE_ID=0 \
    IMAGE_CACHE_AMOUNT=1 \
    IMAGE_DOWNLOADER_AMOUNT=1 \
    RABBITMQ_HOST=rabbitmq \
    Q2_CACHE_REQUEST_QUEUE=q2_cache_requests \
    CONTROL_EXCHANGE=control_image_downloader \
    Q2_RESULT_MARKER_EXCHANGE=q2_result_markers \
    RESULTS_QUEUE_PREFIX=resultados \
    GATEWAY_IDS=0 \
    CACHE_DATA_DIR=/data/cache \
    CACHE_REQUIRE_MOUNT=1 \
    HEARTBEAT_PORT=9000 \
    CACHE_ELECTION_PORT=9001 \
    IMAGE_TRANSFER_PORT=9100 \
    IMAGE_TRANSFER_IDLE_SECONDS=30 \
    CACHE_MAX_TRANSFERS=2 \
    CACHE_MAX_PENDING_COMMANDS=64 \
    PUBLISHER_IDLE_SECONDS=30

COPY common ./common
COPY nodes/image_cache ./nodes/image_cache
ENTRYPOINT ["python3", "-m", "nodes.image_cache.main"]
