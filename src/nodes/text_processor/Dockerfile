FROM python:3.12-slim

WORKDIR /app

COPY nodes/text_processor/requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt
RUN python3 -m nltk.downloader -d /usr/share/nltk_data stopwords

ENV PYTHONUNBUFFERED=1 \
    HEARTBEAT_PORT=9000 \
    NLTK_DATA=/usr/share/nltk_data \
    TEXT_PROCESSOR_ID=0 \
    TEXT_PROCESSOR_AMOUNT=1 \
    CLASSIFIER_AMOUNT=1 \
    WORD_COUNTER_AMOUNT=1 \
    AVERAGE_AMOUNT=1 \
    COMPARATOR_AMOUNT=1 \
    RABBITMQ_HOST=rabbitmq \
    TEXT_QUEUE=texto \
    CONTROL_EXCHANGE=control_text_processor \
    WORDS_QUEUE_PREFIX=palabras \
    AVERAGE_QUEUE_PREFIX=promedio \
    COMPARISON_QUEUE_PREFIX=comparacion \
    DATA_DIR=/data \
    OUTBOX_MAX_PENDING_BYTES=67108864 \
    MAX_BATCH_ROWS=2000 \
    MAX_BATCH_BYTES=1048576

COPY common ./common
COPY nodes/text_processor .

ENTRYPOINT ["python3", "main.py"]
