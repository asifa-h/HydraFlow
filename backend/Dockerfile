FROM python:3.12.11-slim-bookworm
WORKDIR /app
COPY backend/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY lakehouse lakehouse
COPY backend backend
USER 65534:65534
ENV PYTHONUNBUFFERED=1
