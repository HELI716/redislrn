FROM python:3.12-slim

WORKDIR /app

COPY services/cart/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY services/cart/src ./src

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

CMD ["python", "src/worker.py"]
