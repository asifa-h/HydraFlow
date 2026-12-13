FROM python:3.12.11-slim-bookworm
RUN pip install --no-cache-dir h5py==3.13.0 numpy==1.26.4 pyarrow==19.0.1 boto3==1.39.10 && pip check
WORKDIR /satellite
USER 65534:65534
ENTRYPOINT ["python","imerg.py"]
