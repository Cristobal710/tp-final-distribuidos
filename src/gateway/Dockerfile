FROM python:3.12-alpine

WORKDIR /app

COPY gateway/requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

ENV PYTHONUNBUFFERED=1 \
    SERVER_HOST=0.0.0.0 \
    SERVER_PORT=5678 \
    GATEWAY_ID=0 \
    RABBITMQ_HOST=rabbitmq \
    CLASSIFICATION_QUEUE=clasificacion \
    CLASSIFIER_CONTROL_EXCHANGE=control_clasificador \
    FILTER_CONTROL_EXCHANGE=control_filter_biography \
    DOWNLOADER_CONTROL_EXCHANGE=control_image_downloader \
    RESULTS_QUEUE_PREFIX=resultados \
    CLASSIFIER_AMOUNT=1 \
    FILTER_BIOGRAPHY_AMOUNT=1 \
    IMAGE_DOWNLOADER_AMOUNT=1 \
    COMPARATOR_AMOUNT=1

COPY common ./common
COPY gateway .

ENTRYPOINT ["python3", "main.py"]
