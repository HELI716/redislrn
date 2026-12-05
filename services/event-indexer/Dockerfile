FROM python:3.12-slim

WORKDIR /app

COPY services/event-indexer/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY services/event-indexer/src ./src

ENV PYTHONUNBUFFERED=1

CMD ["python", "src/worker.py"]
