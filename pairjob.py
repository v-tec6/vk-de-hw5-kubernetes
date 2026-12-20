"""Расчёт пар навыков (вариант 3, Java) как задача Kubernetes.

Режимы:
  python pairjob.py count   - считает часть файла (или весь файл, если задача не индексная)
  python pairjob.py merge   - складывает частичные результаты, пишет итог и сравнивает с ДЗ 3

Одиночный Job: читает весь файл подряд кусками SUB_MB, результат пишет в OUT_PREFIX/single/.
Индексный Job (completionMode: Indexed): под с номером JOB_COMPLETION_INDEX обрабатывает
свой сплит файла [i*SPLIT_MB, (i+1)*SPLIT_MB) и кладёт частичный счётчик в OUT_PREFIX/parts/.
Внутри сплита данные читаются кусками SUB_MB, чтобы пик памяти не зависел от размера сплита.
"""
import csv
import hashlib
import io
import itertools
import json
import os
import resource
import sys
import time
from collections import Counter

from common import BUCKET, COL, COLUMNS, KEY_SEP, RAW_KEY, is_java, parse_skills, s3_client
from mr import HEADER_PREFIX, read_split

csv.field_size_limit(sys.maxsize)

MB = 1 << 20
SPLIT_MB = int(os.environ.get('SPLIT_MB', '64'))
SUB_MB = int(os.environ.get('SUB_MB', '16'))
OUT_PREFIX = os.environ.get('OUT_PREFIX', 'results/k8s')
REF_KEY = 'results/mr/skills_2.csv'          # результат ДЗ 3 (MapReduce), эталон для сравнения
NAME = os.environ.get('HOSTNAME', 'local')


def log(msg):
    print(f'{time.strftime("%H:%M:%S")} [{NAME}] {msg}', flush=True)


def read_int(path):
    try:
        with open(path) as f:
            v = f.read().strip()
        return None if v == 'max' else int(v)
    except (OSError, ValueError):
        return None


def mem_info():
    """Память пода в МиБ: пик по cgroup (то, что считает ядро и из-за чего убивает по OOM),
    текущее значение и лимит; плюс пик RSS самого процесса."""
    peak = read_int('/sys/fs/cgroup/memory.peak')
    if peak is None:
        peak = read_int('/sys/fs/cgroup/memory/memory.max_usage_in_bytes')
    cur = read_int('/sys/fs/cgroup/memory.current')
    if cur is None:
        cur = read_int('/sys/fs/cgroup/memory/memory.usage_in_bytes')
    lim = read_int('/sys/fs/cgroup/memory.max')
    if lim is None:
        lim = read_int('/sys/fs/cgroup/memory/memory.limit_in_bytes')
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024      # Linux: КиБ -> МиБ
    f = lambda x: 'n/a' if x is None else f'{x / MB:.1f}'
    return f'cgroup_peak={f(peak)} MiB, cgroup_now={f(cur)} MiB, cgroup_limit={f(lim)} MiB, rss_peak={rss:.1f} MiB'


def count_pairs(data, pairs, st):
    for line in data.split(b'\n'):
        if not line or line.startswith(HEADER_PREFIX):
            continue
        st['lines'] += 1
        if b'java' not in line.lower():
            continue
        row = next(csv.reader([line.decode('utf-8')]))
        if len(row) != len(COLUMNS):
            st['bad_rows'] += 1
            continue
        if not is_java(row[COL['name']], row[COL['role']]):
            continue
        st['java'] += 1
        skills = parse_skills(row[COL['key_skills']])
        if not skills:
            continue
        st['java_with_skills'] += 1
        for combo in itertools.combinations(skills, 2):
            pairs[KEY_SEP.join(combo)] += 1
            st['pairs_emitted'] += 1


def to_csv(pairs):
    rows = sorted(pairs.items(), key=lambda kv: (-kv[1], kv[0]))      # как в ДЗ 3
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator='\n')
    w.writerow(['key', 'count'])
    w.writerows(rows)
    return buf.getvalue().encode('utf-8')


def top10(csv_bytes):
    rows = list(csv.reader(io.StringIO(csv_bytes.decode('utf-8'))))[1:11]
    return [(k, int(c)) for k, c in rows]


def report(client, pairs, st, key):
    data = to_csv(pairs)
    client.put_object(Bucket=BUCKET, Key=key, Body=data)
    md5 = hashlib.md5(data).hexdigest()
    log(f'итог записан: s3://{BUCKET}/{key}, {len(data)} байт, md5={md5}')
    log(f'статистика: {dict(st)}; различных пар: {len(pairs)}')
    ref = client.get_object(Bucket=BUCKET, Key=REF_KEY)['Body'].read()
    log(f'эталон ДЗ 3 ({REF_KEY}): {len(ref)} байт, md5={hashlib.md5(ref).hexdigest()}')
    log('СОВПАДАЕТ с ДЗ 3 побайтно' if ref == data else 'НЕ СОВПАДАЕТ с ДЗ 3')
    log('top-10 пар навыков:')
    for i, (k, c) in enumerate(top10(data), 1):
        log(f'  {i:2d}. {c:5d}  {k}')
    log('top-10 совпадает с ДЗ 3' if top10(data) == top10(ref) else 'top-10 НЕ совпадает с ДЗ 3')


def cmd_count():
    client = s3_client()
    size = client.head_object(Bucket=BUCKET, Key=RAW_KEY)['ContentLength']
    idx = os.environ.get('JOB_COMPLETION_INDEX')
    if idx is None:
        start, end, tag = 0, size, 'single'
    else:
        idx = int(idx)
        start, end = idx * SPLIT_MB * MB, min(size, (idx + 1) * SPLIT_MB * MB)
        tag = f'part {idx}'
    log(f'старт ({tag}): файл {size} байт, обрабатываю [{start}, {end}), кусками по {SUB_MB} МиБ')
    log(f'память при старте: {mem_info()}')
    pairs, st = Counter(), Counter()
    t0, pos, n = time.time(), start, 0
    while pos < end:
        nxt = min(pos + SUB_MB * MB, end)
        data = read_split(client, pos, nxt, size)
        count_pairs(data, pairs, st)
        n += 1
        log(f'кусок {n}: [{pos}, {nxt}) {len(data) // MB} МиБ, java={st["java"]}; {mem_info()}')
        del data
        pos = nxt
    log(f'расчёт закончен за {time.time() - t0:.1f} с')
    if idx is None:
        report(client, pairs, st, f'{OUT_PREFIX}/single/skills_2.csv')
    else:
        body = json.dumps({'stats': dict(st), 'pairs': pairs}, ensure_ascii=False).encode('utf-8')
        key = f'{OUT_PREFIX}/parts/part-{idx:03d}.json'
        client.put_object(Bucket=BUCKET, Key=key, Body=body)
        log(f'частичный результат: s3://{BUCKET}/{key}, {len(body)} байт')
    log(f'ИТОГ по памяти: {mem_info()}')


def cmd_merge():
    client = s3_client()
    pairs, st = Counter(), Counter()
    resp = client.list_objects_v2(Bucket=BUCKET, Prefix=f'{OUT_PREFIX}/parts/')
    keys = sorted(o['Key'] for o in resp.get('Contents', []))
    log(f'merge: найдено частичных результатов: {len(keys)}')
    for key in keys:
        obj = json.loads(client.get_object(Bucket=BUCKET, Key=key)['Body'].read())
        pairs.update(obj['pairs'])
        st.update(obj['stats'])
        log(f'  {key}: пар {len(obj["pairs"])}, вакансий java {obj["stats"].get("java", 0)}')
    report(client, pairs, st, f'{OUT_PREFIX}/skills_2.csv')
    log(f'ИТОГ по памяти: {mem_info()}')


if __name__ == '__main__':
    {'count': cmd_count, 'merge': cmd_merge}[sys.argv[1]]()
