FROM python:3.12-alpine

WORKDIR /app

COPY nodes/top20/requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

ENV PYTHONUNBUFFERED=1 \
    HEARTBEAT_PORT=9000 \
    TOP20_ID=0 \
    WORD_COUNTER_AMOUNT=1 \
    RABBITMQ_HOST=rabbitmq \
    TOP20_QUEUE_PREFIX=top20 \
    RESULTS_QUEUE_PREFIX=resultados \
    TOP_SIZE=20 \
    PUBLISHER_IDLE_SECONDS=30 \
    DATA_DIR=/data \
    OUTBOX_MAX_PENDING_BYTES=67108864

COPY common ./common
COPY q3q4 ./q3q4
COPY nodes/top20 .

ENTRYPOINT ["python3", "main.py"]
