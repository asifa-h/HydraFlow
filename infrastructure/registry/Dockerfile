FROM python:3.12.11-slim-bookworm
RUN pip install --no-cache-dir --disable-pip-version-check jsonschema==4.25.0
COPY contracts.py /registry/contracts.py
USER 65534:65534
ENTRYPOINT ["python", "/registry/contracts.py"]
