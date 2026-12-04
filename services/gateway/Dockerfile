FROM python:3.12-slim

WORKDIR /app

COPY services/gateway/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY services/gateway/src ./src

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app
EXPOSE 8080

CMD ["python", "src/app.py"]
