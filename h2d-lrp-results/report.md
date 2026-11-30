# №7.3. Два порядка плановой H2D с LRP

Коммит 2274bbb484a81b24bb150b7fc76e561f1b06c561. Регрессия относительно cdac9c8.

FIFO удерживает резерв в ходе H2D. Если очередь операций доходит до DROP того же чанка, исполнитель ждёт завершения H2D, последнего Compute и нужного сохранения на CPU. LOAD и DROP остаются в журнале, даже если между ними чанк ни разу не использовался.

## Контрольные прогоны

GPU 768 МиБ, слоты 0,75 МиБ. H2D и D2H по 12 ГБ/с на mbs1 и по 0,4 ГБ/с на mbs4. В каждой паре меняется только способ формирования запросов H2D.

| Трасса | Compute Order | Жертва | Sorting | Порядок потребления, с | Обратный проход, с | Δ makespan, мс |
|---|---|---|---|---:|---:|---:|
| mbs1 | submit-time | Belady | OFF | 248.056223 | 248.056158 | -0.066 |
| mbs1 | submit-time | Belady | ON | 248.056223 | 248.056158 | -0.066 |
| mbs1 | submit-time | MRS | OFF | 247.523801 | 247.523801 | +0.000 |
| mbs1 | submit-time | MRS | ON | 247.523801 | 247.523801 | +0.000 |
| mbs1 | submit-time | LRU | OFF | 247.523801 | 247.523801 | +0.000 |
| mbs1 | submit-time | LRU | ON | 247.523801 | 247.523801 | +0.000 |
| mbs1 | topological | Belady | OFF | 248.023123 | 248.023188 | +0.066 |
| mbs1 | topological | Belady | ON | 248.023123 | 248.023188 | +0.066 |
| mbs1 | topological | MRS | OFF | 247.373069 | 247.373069 | +0.000 |
| mbs1 | topological | MRS | ON | 247.373069 | 247.373069 | +0.000 |
| mbs1 | topological | LRU | OFF | 247.373069 | 247.373069 | +0.000 |
| mbs1 | topological | LRU | ON | 247.373069 | 247.373069 | +0.000 |
| mbs4 | submit-time | Belady | OFF | 1151.191511 | 1157.934954 | +6743.443 |
| mbs4 | submit-time | Belady | ON | 1151.191511 | 1157.934954 | +6743.443 |
| mbs4 | submit-time | MRS | OFF | 1139.387446 | 1139.580102 | +192.655 |
| mbs4 | submit-time | MRS | ON | 1139.387446 | 1139.580102 | +192.655 |
| mbs4 | submit-time | LRU | OFF | 1140.432653 | 1140.432653 | +0.000 |
| mbs4 | submit-time | LRU | ON | 1140.432653 | 1140.432653 | +0.000 |
| mbs4 | topological | Belady | OFF | 1148.865060 | 1157.053509 | +8188.449 |
| mbs4 | topological | Belady | ON | 1148.865060 | 1157.053509 | +8188.449 |
| mbs4 | topological | MRS | OFF | 1141.222578 | 1141.275749 | +53.171 |
| mbs4 | topological | MRS | ON | 1141.222578 | 1141.275749 | +53.171 |
| mbs4 | topological | LRU | OFF | 1142.464439 | 1142.495984 | +31.544 |
| mbs4 | topological | LRU | ON | 1142.464439 | 1142.495984 | +31.544 |

Положительное Δ означает более длинный makespan при обратном проходе. В metrics.csv также указаны объёмы H2D/D2H, простой Compute, занятость линий, GPU-память и наблюдавшееся время расчёта планировщика. Отдельные причины простоя в этой серии не оценивались.

## Регрессия

Валидатор принял все 24 новых расписания и все 76 прежних. Для прежних расписаний совпали makespan, число событий и SHA-256 полного упорядоченного журнала. В regression.csv приведены оба отпечатка. В new-schedules.csv приведены отпечатки новых журналов. Pytest — 247 прошли, 2 ожидаемых xfail, 124 подтеста.

## Воспроизведение

Из корня проекта:

```bash
for trace in mbs1 mbs4; do
  case "$trace" in
    mbs1) rate=12 ;;
    mbs4) rate=0.4 ;;
  esac
  for order in topological submit-time; do
    python scripts/benchmark_nntile_graph.py "examples/tasks_$trace.rec" --capacities-mib 768 --chunk-mib 0.75 --h2d-gbps "$rate" --d2h-gbps "$rate" --compute-order "$order" --compare-h2d-plan --output "results/h2d/${trace}_${order}.csv"
    PYTHONPATH=src python scripts/snapshot_mrs_schedules.py "examples/tasks_$trace.rec" --compute-order "$order" --output "results/h2d/${trace}_${order}_schedules.csv"
  done
done
```
