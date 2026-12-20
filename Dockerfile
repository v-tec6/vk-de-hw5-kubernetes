# Образ расчёта пар навыков (вариант 3, Java) для Kubernetes.
# BASE можно заменить на локальный образ с boto3, если Docker Hub недоступен:
#   docker build --build-arg BASE=hw3:latest -t pairs:1 .
ARG BASE=python:3.12-slim
FROM ${BASE}
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
WORKDIR /app
COPY common.py mr.py pairjob.py upload.py /app/
