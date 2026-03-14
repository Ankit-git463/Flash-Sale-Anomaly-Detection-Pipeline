FROM python:3.11-slim

WORKDIR /app

# Install snappy compression support (needed for kafka-python snappy)
RUN apt-get update && apt-get install -y --no-install-recommends \
    libsnappy-dev gcc && \
    rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt python-snappy

COPY schema.py .
COPY producer.py .

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:9092
ENV KAFKA_TOPIC=raw-logs
ENV PRODUCER_RATE=1000

CMD ["python", "producer.py", "--mode", "normal"]
