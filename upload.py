"""Копирует объекты из старого RustFS (Docker, ДЗ 2) в RustFS внутри кластера.
Источник и приёмник задаются переменными SRC и DST (адреса S3)."""
import os
import sys

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

BUCKET = 'hh-lake'
KEYS = ['raw/it_vacancies_2024.csv', 'results/mr/skills_2.csv']


def client(url):
    return boto3.client('s3', endpoint_url=url, aws_access_key_id='rustfsadmin',
                        aws_secret_access_key='rustfsadmin', region_name='us-east-1',
                        config=Config(s3={'addressing_style': 'path'}, retries={'max_attempts': 5}))


src, dst = client(os.environ['SRC']), client(os.environ['DST'])
try:
    dst.create_bucket(Bucket=BUCKET)
except ClientError as e:
    print('create_bucket:', e.response['Error']['Code'])
for key in KEYS:
    tmp = '/tmp/obj'
    print('скачиваю', key, flush=True)
    src.download_file(BUCKET, key, tmp)
    print('загружаю', key, os.path.getsize(tmp), 'байт', flush=True)
    dst.upload_file(tmp, BUCKET, key)
    size = dst.head_object(Bucket=BUCKET, Key=key)['ContentLength']
    print('в кластере:', key, size, 'байт', flush=True)
    os.remove(tmp)
    if size != src.head_object(Bucket=BUCKET, Key=key)['ContentLength']:
        sys.exit('размеры не совпали')
print('готово')
