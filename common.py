"""Общие настройки и функции для MapReduce и DuckDB (ДЗ 3, вариант 3: Java)."""
import os
import re

import boto3
from botocore.config import Config

S3_ENDPOINT = os.environ.get('S3_ENDPOINT', 'http://rustfs:9000')
S3_ACCESS_KEY = os.environ.get('S3_ACCESS_KEY', 'rustfsadmin')
S3_SECRET_KEY = os.environ.get('S3_SECRET_KEY', 'rustfsadmin')
BUCKET = os.environ.get('BUCKET', 'hh-lake')
RAW_KEY = os.environ.get('RAW_KEY', 'raw/it_vacancies_2024.csv')

# Условие варианта 3 «Программист, разработчик на Java»:
# роль «Программист, разработчик» и в названии есть слово Java (но не JavaScript).
# Выражения специально без lookahead/lookbehind: ровно они же стоят в SQL для DuckDB (RE2).
ROLE = 'Программист, разработчик'
JAVA_RE_TEXT = r'(^|[^a-zа-яё])java([^a-zа-яё]|$)'
JAVA_SCRIPT_RE_TEXT = r'java +script'
JAVA_RE = re.compile(JAVA_RE_TEXT)
JAVA_SCRIPT_RE = re.compile(JAVA_SCRIPT_RE_TEXT)

# Колонки CSV (номера нужны MapReduce, который разбирает строки сам)
COLUMNS = ['source', 'vacancy_id', 'status', 'snapshot_date', 'published_at', 'area',
           'employer_id', 'employer_inn', 'employer_ogrn', 'employer_name', 'name', 'role',
           'sphere', 'salary_from', 'salary_to', 'currency', 'gross', 'experience', 'schedule',
           'employment', 'key_skills', 'description', 'url']
COL = {c: i for i, c in enumerate(COLUMNS)}

KEY_SEP = ' | '   # разделитель навыков в ключе пары/тройки


def s3_client():
    return boto3.client(
        's3', endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY,
        region_name='us-east-1',
        config=Config(s3={'addressing_style': 'path'}, retries={'max_attempts': 5}))


def is_java(name, role):
    if role != ROLE:
        return False
    low = name.lower()
    return JAVA_RE.search(low) is not None and JAVA_SCRIPT_RE.search(low) is None


def parse_skills(text):
    """'Java; Spring; Java' -> ['Java', 'Spring'] (без пробелов по краям, без повторов, по алфавиту)."""
    return sorted({s.strip(' ') for s in text.split(';') if s.strip(' ')})
