FROM python:3.9-slim

WORKDIR /app

RUN pip install --no-cache-dir kafka-python requests

COPY producer.py .

CMD ["python", "-u", "producer.py"]