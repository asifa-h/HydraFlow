FROM python:3.12.11-slim-bookworm
WORKDIR /app
COPY backend/requirements.txt .
RUN python -m pip install --no-cache-dir --upgrade pip==26.3.1 && python -m pip install --no-cache-dir -r requirements.txt && pip check
COPY lakehouse lakehouse
COPY backend backend
USER 65534:65534
ENV PYTHONUNBUFFERED=1
