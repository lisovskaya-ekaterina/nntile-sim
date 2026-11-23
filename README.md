# NNTile Simulator

Симулятор строит расписание вычислений на GPU и передач между CPU и GPU при ограниченной памяти. Входные данные — трасса задач, ёмкость памяти и скорости передачи в обоих направлениях.

**[Итоговый отчёт](nntile-report.html)** · [Числа для таблицы сравнения](docs/data/benchmark.csv) · [Модель и алгоритм](ALGORITHM.md)

## Запуск на macOS или Linux

Из корня проекта, с Python 3.10 или новее:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e . pytest
python -m pytest -q
python dashboard_server.py
```

Откройте http://127.0.0.1:8765 в браузере. Отчёт можно открыть напрямую из файла, в том числе без сети.

## Повторить сравнение

Обе команды запускают LRU, Belady и Global Planner. Порядок Compute топологический. В файле метрик время измеряется в микросекундах, в итоговом отчёте — в секундах. Рядом с результатом каждой команды сохраняется CSV с событиями.

```bash
python scripts/benchmark_nntile_graph.py examples/tasks_mbs1.rec \
  --capacities-mib 768 --h2d-gbps 0.5 --d2h-gbps 0.5 --chunk-mib 0.75 \
  --compute-order topological --output results/mbs1.csv

python scripts/benchmark_nntile_graph.py examples/tasks_mbs4.rec \
  --capacities-mib 768 --h2d-gbps 0.4 --d2h-gbps 0.4 --chunk-mib 0.75 \
  --compute-order topological --output results/mbs4.csv
```

## Структура

| Расположение | Содержимое |
|---|---|
| [examples](examples/) | Две трассы обучения |
| [src/nntile_sim](src/nntile_sim/) | Парсер, модель памяти, симулятор и планировщик |
| [scripts](scripts/) | Сравнение политик, проверка расписаний и анализ размера данных |
| [tests](tests/) | Проверки модели, политик и известных оптимумов |
| [docs/data](docs/data/) | Итоговые результаты для двух трасс |
| [dashboard_server.py](dashboard_server.py) | Локальный сервер интерактивной панели |

Для анализа трасс, запуска отдельных политик и построения графиков доступны команды `nntile-trace`, `nntile-sim` и `nntile-plot`. Список аргументов каждой команды выводится с `--help`. Папка `results/` создаётся при прогонах.
