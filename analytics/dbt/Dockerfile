FROM python:3.12.11-slim-bookworm
RUN pip install --no-cache-dir dbt-core==1.9.8 dbt-trino==1.9.3
WORKDIR /project
ENTRYPOINT ["dbt"]
