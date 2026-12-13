FROM python:3.12.11-slim-bookworm
RUN pip install --no-cache-dir great-expectations==1.7.1 pandas==2.1.4 'numpy==1.26.4' 'psycopg[binary]==3.2.9' && pip check
ENV HOME=/tmp GX_ANALYTICS_ENABLED=false PYTHONUNBUFFERED=1
WORKDIR /tmp
USER 65534:65534
CMD ["python","/quality/check.py"]
