"""Собственный MapReduce: частоты навыков, пар и троек навыков для вакансий Java.

Схема:
  1. Мастер (этот процесс) узнаёт размер объекта в S3 и режет его на сплиты по --chunk-mb.
  2. Map-задача (отдельный процесс) читает свой сплит из S3 запросом Range, выравнивает
     его по границам строк, отбирает вакансии варианта, для каждой выдаёт пары
     (размер, ключ) -> 1 для всех сочетаний из 1, 2 и 3 навыков.
     Комбайнер (если включён) сразу суммирует одинаковые ключи внутри задачи.
     Выход раскладывается по R партициям (crc32(ключ) % R) в файлы на локальном диске.
  3. Shuffle: reduce-задача r забирает файлы партиции r у всех map-задач.
  4. Reduce суммирует значения по ключу.
  5. Мастер собирает результат, сортирует и кладёт в S3: results/mr/skills_1.csv, _2, _3.

Отказоустойчивость: каждая задача пишет в каталог своей попытки и «коммитит» его
переименованием только после успешного завершения. Если процесс задачи упал
(ненулевой код выхода), мастер перезапускает её (до --max-attempts раз).
Для проверки есть --fail-map N: map-задача N «падает» на первой попытке (os._exit).
"""
import argparse
import csv
import io
import itertools
import json
import multiprocessing as mp
import os
import shutil
import sys
import time
import zlib
from collections import Counter, defaultdict

from common import (BUCKET, COL, COLUMNS, KEY_SEP, RAW_KEY, is_java, parse_skills,
                    s3_client)

csv.field_size_limit(sys.maxsize)
TAIL = 1 << 20          # сколько дочитывать за раз, чтобы закончить последнюю строку сплита
HEADER_PREFIX = b'source,vacancy_id,'


def log(msg):
    print(f'[{time.strftime("%H:%M:%S")}] {msg}', flush=True)


# ---------------------------------------------------------------- чтение сплита из S3

def get_range(client, start, end_incl):
    resp = client.get_object(Bucket=BUCKET, Key=RAW_KEY, Range=f'bytes={start}-{end_incl}')
    return resp['Body'].read()


def read_split(client, start, end, size):
    """Возвращает байты всех строк, которые НАЧИНАЮТСЯ в [start, end)."""
    first = start - 1 if start > 0 else 0          # берём байт перед сплитом, чтобы понять,
    data = get_range(client, first, end - 1)        # начинается ли сплит с новой строки
    if start > 0:
        if data[:1] == b'\n':
            data = data[1:]
        else:                                       # хвост чужой строки - её читает предыдущий сплит
            nl = data.find(b'\n')
            data = data[nl + 1:] if nl >= 0 else b''
    pos = end
    while pos < size and not data.endswith(b'\n') and data:
        nxt = min(pos + TAIL, size)                 # дочитываем последнюю строку до конца
        tail = get_range(client, pos, nxt - 1)
        nl = tail.find(b'\n')
        if nl >= 0:
            data += tail[:nl + 1]
            break
        data += tail
        pos = nxt
    return data


# ---------------------------------------------------------------- map

def map_task(task_id, start, end, size, opts, attempt_dir):
    t0 = time.time()
    if opts['fail_map'] == task_id and opts['attempt'] == 1:
        # имитация отказа маппера: успели прочитать часть данных и записать мусор, затем падение
        os.makedirs(attempt_dir, exist_ok=True)
        with open(os.path.join(attempt_dir, 'r0.tsv'), 'w') as f:
            f.write('partial output of a crashed attempt\n')
        log(f'map {task_id}: attempt 1 CRASH (simulated mapper failure)')
        os._exit(17)

    client = s3_client()
    data = read_split(client, start, end, size)
    t_read = time.time() - t0

    R = opts['reducers']
    stats = Counter(split_bytes=len(data))
    combiner = opts['combiner']
    parts = [Counter() for _ in range(R)] if combiner else [[] for _ in range(R)]

    for line in data.split(b'\n'):
        if not line:
            continue
        if line.startswith(HEADER_PREFIX):
            continue
        stats['lines'] += 1
        if opts['prefilter'] and b'java' not in line.lower():
            continue                                 # дешёвая проверка до разбора CSV
        row = next(csv.reader([line.decode('utf-8')]))
        if len(row) != len(COLUMNS):
            stats['bad_rows'] += 1
            continue
        if not is_java(row[COL['name']], row[COL['role']]):
            continue
        stats['java'] += 1
        skills = parse_skills(row[COL['key_skills']])
        if not skills:
            continue
        stats['java_with_skills'] += 1
        stats[f'n_skills_{min(len(skills), 30)}'] += 1
        for k in (1, 2, 3):
            for combo in itertools.combinations(skills, k):
                key = KEY_SEP.join(combo)
                r = zlib.crc32(key.encode('utf-8')) % R
                stats[f'emitted_{k}'] += 1
                if combiner:
                    parts[r][(k, key)] += 1
                else:
                    parts[r].append((k, key))

    os.makedirs(attempt_dir, exist_ok=True)
    for r in range(R):
        with open(os.path.join(attempt_dir, f'r{r}.tsv'), 'w', encoding='utf-8') as f:
            if combiner:
                for (k, key), c in parts[r].items():
                    f.write(f'{k}\t{key}\t{c}\n')
            else:
                for k, key in parts[r]:
                    f.write(f'{k}\t{key}\t1\n')
    stats['read_s'] = round(t_read, 3)
    stats['total_s'] = round(time.time() - t0, 3)
    with open(os.path.join(attempt_dir, 'stats.json'), 'w') as f:
        json.dump(stats, f)


# ---------------------------------------------------------------- reduce

def reduce_task(r, map_dirs, attempt_dir):
    acc = defaultdict(int)
    shuffle_bytes = 0
    for d in map_dirs:
        path = os.path.join(d, f'r{r}.tsv')
        shuffle_bytes += os.path.getsize(path)
        with open(path, encoding='utf-8') as f:
            for line in f:
                k, key, c = line.rstrip('\n').split('\t')
                acc[(int(k), key)] += int(c)
    os.makedirs(attempt_dir, exist_ok=True)
    with open(os.path.join(attempt_dir, 'out.tsv'), 'w', encoding='utf-8') as f:
        for (k, key), c in acc.items():
            f.write(f'{k}\t{key}\t{c}\n')
    with open(os.path.join(attempt_dir, 'stats.json'), 'w') as f:
        json.dump({'shuffle_bytes': shuffle_bytes, 'keys': len(acc)}, f)


# ---------------------------------------------------------------- планировщик задач

def run_task(target, args):
    """Точка входа процесса задачи: любое исключение -> ненулевой код выхода."""
    try:
        target(*args)
    except Exception as e:                           # noqa: BLE001
        log(f'task error: {e!r}')
        os._exit(1)


def run_phase(name, tasks, workers, max_attempts, workdir):
    """tasks: список (task_id, target, args_builder(attempt, attempt_dir)).
    Возвращает {task_id: каталог закоммиченного результата}."""
    pending = [(tid, target, build, 1) for tid, target, build in tasks]
    running = {}
    done = {}
    while pending or running:
        while pending and len(running) < workers:
            tid, target, build, attempt = pending.pop(0)
            adir = os.path.join(workdir, f'{name}-{tid}', f'attempt-{attempt}')
            shutil.rmtree(adir, ignore_errors=True)
            p = mp.Process(target=run_task, args=(target, build(attempt, adir)))
            p.start()
            running[p] = (tid, target, build, attempt, adir)
        time.sleep(0.02)
        for p in list(running):
            if p.is_alive():
                continue
            p.join()
            tid, target, build, attempt, adir = running.pop(p)
            if p.exitcode == 0:
                final = os.path.join(workdir, f'{name}-{tid}', 'final')
                shutil.rmtree(final, ignore_errors=True)
                os.rename(adir, final)                 # коммит результата попытки
                done[tid] = final
            elif attempt < max_attempts:
                log(f'{name} {tid}: attempt {attempt} failed (exit code {p.exitcode}), '
                    f'retry as attempt {attempt + 1}')
                shutil.rmtree(adir, ignore_errors=True)   # выбрасываем частичный выход
                pending.append((tid, target, build, attempt + 1))
            else:
                raise SystemExit(f'{name} {tid}: failed {max_attempts} times, job aborted')
    return done


# ---------------------------------------------------------------- мастер

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--chunk-mb', type=int, default=64)
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--reducers', type=int, default=4)
    ap.add_argument('--max-attempts', type=int, default=3)
    ap.add_argument('--no-combiner', action='store_true')
    ap.add_argument('--no-prefilter', action='store_true')
    ap.add_argument('--fail-map', type=int, default=-1)
    ap.add_argument('--workdir', default='/tmp/mr')
    ap.add_argument('--out-prefix', default='results/mr')
    ap.add_argument('--local-out', default='out/mr')
    a = ap.parse_args()

    t_start = time.time()
    shutil.rmtree(a.workdir, ignore_errors=True)
    os.makedirs(a.workdir)
    client = s3_client()
    size = client.head_object(Bucket=BUCKET, Key=RAW_KEY)['ContentLength']
    chunk = a.chunk_mb * 1024 * 1024
    splits = [(i, s, min(s + chunk, size)) for i, s in enumerate(range(0, size, chunk))]
    log(f'input s3://{BUCKET}/{RAW_KEY}: {size} bytes, {len(splits)} splits of {a.chunk_mb} MiB, '
        f'workers={a.workers}, reducers={a.reducers}, combiner={not a.no_combiner}, '
        f'prefilter={not a.no_prefilter}')

    def map_builder(tid, start, end):
        def build(attempt, adir):
            opts = {'reducers': a.reducers, 'combiner': not a.no_combiner,
                    'prefilter': not a.no_prefilter, 'fail_map': a.fail_map, 'attempt': attempt}
            return (tid, start, end, size, opts, adir)
        return build

    t0 = time.time()
    map_out = run_phase('map', [(tid, map_task, map_builder(tid, s, e)) for tid, s, e in splits],
                        a.workers, a.max_attempts, a.workdir)
    t_map = time.time() - t0
    stats = Counter()
    for tid in sorted(map_out):
        with open(os.path.join(map_out[tid], 'stats.json')) as f:
            st = json.load(f)
        stats.update({k: v for k, v in st.items() if not k.endswith('_s')})
    log(f'map phase done: {len(map_out)} tasks, {t_map:.2f} s')

    map_dirs = [map_out[tid] for tid in sorted(map_out)]

    def reduce_builder(r):
        def build(attempt, adir):
            return (r, map_dirs, adir)
        return build

    t0 = time.time()
    red_out = run_phase('reduce', [(r, reduce_task, reduce_builder(r)) for r in range(a.reducers)],
                        a.workers, a.max_attempts, a.workdir)
    t_reduce = time.time() - t0
    shuffle_bytes = 0
    result = {1: {}, 2: {}, 3: {}}
    for r in sorted(red_out):
        with open(os.path.join(red_out[r], 'stats.json')) as f:
            shuffle_bytes += json.load(f)['shuffle_bytes']
        with open(os.path.join(red_out[r], 'out.tsv'), encoding='utf-8') as f:
            for line in f:
                k, key, c = line.rstrip('\n').split('\t')
                result[int(k)][key] = int(c)
    log(f'reduce phase done: {len(red_out)} tasks, {t_reduce:.2f} s, '
        f'shuffle data {shuffle_bytes / 1024 / 1024:.2f} MiB')

    t0 = time.time()
    os.makedirs(a.local_out, exist_ok=True)
    for k in (1, 2, 3):
        rows = sorted(result[k].items(), key=lambda kv: (-kv[1], kv[0]))
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator='\n')
        w.writerow(['key', 'count'])
        w.writerows(rows)
        body = buf.getvalue().encode('utf-8')
        s3_key = f'{a.out_prefix}/skills_{k}.csv'
        client.put_object(Bucket=BUCKET, Key=s3_key, Body=body)
        with open(os.path.join(a.local_out, f'skills_{k}.csv'), 'wb') as f:
            f.write(body)
        log(f'saved s3://{BUCKET}/{s3_key}: {len(rows)} keys')
    t_save = time.time() - t0

    print()
    print('=== MapReduce summary ===')
    print(f'lines read:                {stats["lines"]}')
    print(f'bad rows:                  {stats["bad_rows"]}')
    print(f'java vacancies:            {stats["java"]}')
    print(f'java vacancies w/ skills:  {stats["java_with_skills"]}')
    n_hist = {int(k.split('_')[-1]): v for k, v in stats.items() if k.startswith('n_skills_')}
    total_sk = sum(n * c for n, c in n_hist.items())
    print(f'avg skills per vacancy:    {total_sk / max(1, stats["java_with_skills"]):.2f}')
    for k in (1, 2, 3):
        print(f'size {k}: emitted {stats[f"emitted_{k}"]:>9}  distinct keys {len(result[k]):>8}  '
              f'sum of counts {sum(result[k].values()):>9}')
    print(f'time: map {t_map:.2f} s, reduce {t_reduce:.2f} s, save {t_save:.2f} s, '
          f'total {time.time() - t_start:.2f} s')
    for k in (1, 2, 3):
        print(f'--- top 10, size {k} ---')
        for key, c in sorted(result[k].items(), key=lambda kv: (-kv[1], kv[0]))[:10]:
            print(f'{c:6d}  {key}')
    with open(os.path.join(a.local_out, 'n_skills_hist.json'), 'w') as f:
        json.dump(dict(sorted(n_hist.items())), f)


if __name__ == '__main__':
    main()
