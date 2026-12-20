# ДЗ 5. Kubernetes: ресурсы, приоритеты, квоты

Студент: Степанов Виктор Михайлович, ИСУ 467592. Вариант 3 «Программист, разработчик на Java».
Отчёт: `hw5.pdf`.

Расчёт пар навыков из ДЗ 3 запущен как Job в Kubernetes (kind, 2 узла), S3 (RustFS) работает внутри кластера.

## Порядок запуска

```bash
kind create cluster --name hw5 --config kind.yaml
docker build --build-arg BASE=hw3:latest -t pairs:1 .       # или без BASE: python:3.12-slim
kind load docker-image pairs:1 --name hw5
docker save --platform linux/arm64 rustfs/rustfs:latest -o /tmp/rustfs.tar && kind load image-archive /tmp/rustfs.tar --name hw5

kubectl apply -f manifests/00-namespace.yaml -f manifests/10-rustfs.yaml
# перенос данных из старого RustFS (Docker) в кластер
kubectl -n hw5 port-forward --address 0.0.0.0 svc/rustfs 19000:9000 &
docker run --rm --network lab -e SRC=http://rustfs:9000 -e DST=http://host.docker.internal:19000 pairs:1 python upload.py

kubectl apply -f manifests/20-job-single.yaml     # лимит 192Mi; с 64Mi под убивается (OOMKilled)
kubectl apply -f manifests/30-job-parallel.yaml   # 13 сплитов, 4 пода одновременно
kubectl apply -f manifests/31-job-merge.yaml      # слияние и сравнение с ДЗ 3
kubectl apply -f manifests/40-job-pending.yaml    # Pending из-за CPU
kubectl apply -f manifests/50-priority.yaml -f manifests/51-low-workload.yaml
kubectl apply -f manifests/52-high-pod.yaml       # вытеснение
kubectl apply -f manifests/60-quota.yaml -f manifests/61-job-quota.yaml   # квота
```

## Файлы

- `pairjob.py` - расчёт (режимы `count` и `merge`), `common.py`, `mr.py` - из ДЗ 3, `upload.py` - перенос данных.
- `manifests/` - манифесты Kubernetes, `logs/` - выводы запусков (префикс - номер этапа).

## Результаты

- OOMKilled при лимите 64 МиБ (код 137); пик памяти 125,4 МиБ; выбранный лимит 192 МиБ (запас около 50 %).
- Итог (одиночный и параллельный Job) совпал с ДЗ 3 побайтно: md5 `b761dac2124c936bf0d1846cfd44167c`, top-10 совпадает.
- Pending (`Insufficient cpu`), вытеснение по PriorityClass, квота `exceeded quota` - см. `logs/06_*` ... `logs/08_*` и отчёт.
