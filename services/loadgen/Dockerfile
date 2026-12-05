FROM python:3.12-slim

WORKDIR /app

COPY services/loadgen/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY services/loadgen/src ./src

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

CMD ["python", "src/flood.py"]
