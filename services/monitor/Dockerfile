FROM python:3.12-slim

WORKDIR /app

COPY services/monitor/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY services/monitor/src ./src

ENV PYTHONUNBUFFERED=1

CMD ["python", "src/monitor.py"]
