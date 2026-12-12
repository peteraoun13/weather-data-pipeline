FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY weather_pipeline ./weather_pipeline
COPY fixtures ./fixtures
COPY sql ./sql
COPY tests ./tests
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app
