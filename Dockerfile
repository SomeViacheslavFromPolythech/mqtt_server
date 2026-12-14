FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY greenhouse_service.py simulator.py ./
COPY www ./www
COPY tests ./tests

EXPOSE 8080

CMD ["python", "greenhouse_service.py", "--mqtt-host", "mqtt", "--http-host", "0.0.0.0", "--http-port", "8080"]
