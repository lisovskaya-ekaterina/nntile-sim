# Воспроизводимость исследования точного поиска NNTile-sim

Контрольная версия исходников: **`3e53b9a`**. Основной отчёт: [mathematical-optimization.md](../mathematical-optimization.md).

В этом каталоге сохранены оригинальные экспериментальные материалы этапов 2–3. Скрипты запускаются отдельно от production-кода, используют импорт из контрольной версии `src/nntile_sim`, в ряде опытов копируют исходный текст функции `exact_us()` через `inspect.getsource()` и инструментируют его в частном пространстве имён через `exec`. Они **не перезаписывают файлы репозитория** и не являются готовыми изменениями Global Planner. На этапе 1 использовались штатные тесты контрольной версии; отдельного исследовательского скрипта и сырого лога того запуска в доступных материалах нет (см. [сводку этапа 1](results/stage1-summary.md)). При подготовке пакета исследования не перезапускались.

## Состав и происхождение материалов

| Этап | Скрипт | Оригинальный журнал | Назначение |
|---|---|---|---|
| 2 | [audit_exact_small.py](scripts/audit_exact_small.py) | [audit_exact_small_results.txt](results/audit_exact_small_results.txt) | Независимый поиск с явными CPU/GPU-версиями и точной сеткой, 227 сравнений, рост состояний, EX-01–03 |
| 2 | [audit_exact_extensions.py](scripts/audit_exact_extensions.py) | [audit_exact_extensions_results.txt](results/audit_exact_extensions_results.txt) | A*, eager-контрпример, 500 случайных сравнений, уменьшенные задачи упаковки передач |
| 2 | [audit_exact_budget.py](scripts/audit_exact_budget.py) | [audit_exact_budget_results.txt](results/audit_exact_budget_results.txt) | Сертификация прерванного поиска, 500 проверок интервалов |
| 3 | [audit_symmetry.py](scripts/audit_symmetry.py) | [audit_symmetry_results.txt](results/audit_symmetry_results.txt) | Канонизация, четыре варианта поиска, состояния, heap, время, Python-память, 122 случайных допустимых экземпляра |
| 3 | [audit_repeat.py](scripts/audit_repeat.py) | [audit_repeat_results.txt](results/audit_repeat_results.txt) | Семь повторов времени после прогрева; отдельные процессы для RSS |
| 3 | [audit_consistency.py](scripts/audit_consistency.py) | [audit_consistency_results.txt](results/audit_consistency_results.txt) | Проверка всех достижимых переходов 262 малых экземпляров |
| 3 | [audit_uniform_complexity.py](scripts/audit_uniform_complexity.py) | [audit_uniform_complexity_results.txt](results/audit_uniform_complexity_results.txt) | Шесть экземпляров редукции из Independent Set |
| 3 | [audit_proof_recheck.py](scripts/audit_proof_recheck.py) | [audit_proof_recheck_results.txt](results/audit_proof_recheck_results.txt) | Настоящие YES/NO экземпляры 3-Partition и расхождение повторных W/R доступов |

Исходные архивы прошлых этапов: `audit_exact_small_3e53b9a.zip` и `audit_exact_stage3_3e53b9a.zip`. Повторяющиеся скрипты в них побайтно совпали и сохранены один раз. Все 8 скриптов, все 8 оригинальных журналов и [исходная инструкция этапа 3](README_exact_stage3.txt) сохранены побайтно, без переписывания или подгонки результатов. Сводка этапа 1 — вновь оформленная справочная запись по предыдущему отчёту, **не оригинальный журнал**. [SHA256SUMS](SHA256SUMS) фиксирует контрольные суммы сохранённых оригиналов. Проверить целостность можно из этого каталога командой `sha256sum -c SHA256SUMS` (или `shasum -a 256 -c SHA256SUMS` на macOS).

## Среда, зависимости и подготовка

- Исходный репозиторий: `3e53b9a`. Версия `exact_us()` в этом коммите имеет лимиты 10 чанков, 12 задач, 200 000 различных обнаруженных состояний по умолчанию. Прототипы используют текстовые замены конкретных строк, поэтому не гарантируются на других версиях, даже если API не изменился.
- `pyproject.toml` требует Python >=3.10, `networkx>=3.0`, `plotly>=5.0`. Исследовательские скрипты используют стандартную библиотеку (`fractions`, `heapq`, `random`, `itertools`, `inspect`, `ast`, `tracemalloc`, `statistics`, `multiprocessing`, `resource` и др.), а также модули исходного проекта. CP-SAT/MILP/OR-Tools не требуются и в проведённых экспериментах не использовались.
- Историческая среда повторных измерений: Python 3.13.5, GCC 14.2.0, Linux 6.18.64 x86_64, glibc 2.41. Точные версии сторонних зависимостей, модель CPU, объём RAM, частоты и системная нагрузка в исходных журналах не зафиксированы. Не следует трактовать данный пакет как зафиксированный контейнер окружения.
- Для повторного замера RSS рекомендуется Linux: `ru_maxrss` в Linux измеряется в КиБ, на macOS — в байтах; оригинальный скрипт печатает Linux-ориентированное имя поля и единицу не преобразует. В Windows `resource` обычно недоступен. Остальные скрипты не требуют GPU, исходных NNTile-трасс или интернет-доступа при запуске после установки зависимостей.
- Для штатных тестов первого этапа нужен `pytest` (и поддержка subtests, соответствующая вашей версии pytest, при необходимости `pytest-subtests`).

Пакет предполагается добавить в корень репозитория с путями `docs/research/...`. Чтобы не менять рабочую ветку и не публиковать ничего в Git, можно использовать отдельную локальную копию/архив контрольной версии. Далее команды выполняются из корня этой копии. Если исследовательская папка хранится отдельно, достаточно указать её фактический абсолютный путь в переменной `AUDIT`.

```bash
# Сверить версию, если это Git checkout (без изменения ветки):
git rev-parse --short HEAD
# Ожидается 3e53b9a; для распакованного архива без .git сверяется происхождение архива.

python3 -m venv .venv
source .venv/bin/activate
python -m pip install 'networkx>=3.0' 'plotly>=5.0'
# Для повторной проверки штатных тестов (не нужно для скриптов):
# python -m pip install pytest pytest-subtests

export PYTHONPATH="$PWD/src"
export AUDIT="$PWD/docs/research/exact-search/scripts"
# Выход повторных запусков сохраняется ОТДЕЛЬНО от исторических логов:
export OUT="$PWD/docs/research/exact-search-reproduced"
mkdir -p "$OUT"
```

Зависимости импортируемых скриптов:

```text
audit_exact_small.py
audit_exact_extensions.py -> audit_exact_small.py
audit_exact_budget.py     -> audit_exact_small.py
audit_symmetry.py         -> audit_exact_small.py, audit_exact_extensions.py
audit_repeat.py           -> audit_symmetry.py
audit_consistency.py      -> audit_symmetry.py
audit_uniform_complexity.py -> audit_exact_small.py
audit_proof_recheck.py    -> audit_exact_small.py, audit_exact_extensions.py
```

Не разносить файлы по отдельным директориям: импорты вида `from audit_exact_small import *` рассчитаны на совместное хранение. Запускать скрипты обычными отдельными процессами Python (особенно `audit_repeat.py`, где используется `spawn`). При необходимости сверки исходной функции импортируемый путь можно посмотреть с помощью `python -c 'import nntile_sim.core.exact_small as m; print(m.__file__)'`.

## Команды повторного запуска

Команды ниже не выполнялись при консолидации отчёта. Они предназначены для воспроизведения позже. `tee` записывает новый результат только в `$OUT`, а оригинальные файлы `results/` остаются неизменными. В Bash `set -o pipefail` позволяет не потерять ненулевой код завершения Python.

```bash
set -o pipefail

# Этап 1: штатные тесты в исходном репозитории
python -m pytest -q \
  tests/test_transfer_lower_bound.py \
  tests/test_transfer_bound_examples.py \
  tests/test_global_planner.py \
  tests/test_mrs.py \
  tests/test_partial_prefetch.py \
  2>&1 | tee "$OUT/stage1-pytest.txt"

# Этап 2
python "$AUDIT/audit_exact_small.py" | tee "$OUT/audit_exact_small_results.txt"
python "$AUDIT/audit_exact_extensions.py" | tee "$OUT/audit_exact_extensions_results.txt"
python "$AUDIT/audit_exact_budget.py" | tee "$OUT/audit_exact_budget_results.txt"

# Этап 3
python "$AUDIT/audit_symmetry.py" | tee "$OUT/audit_symmetry_results.txt"
python "$AUDIT/audit_repeat.py" | tee "$OUT/audit_repeat_results.txt"
python "$AUDIT/audit_consistency.py" | tee "$OUT/audit_consistency_results.txt"
python "$AUDIT/audit_uniform_complexity.py" | tee "$OUT/audit_uniform_complexity_results.txt"
python "$AUDIT/audit_proof_recheck.py" | tee "$OUT/audit_proof_recheck_results.txt"
```

Если pytest не установлен и нужен только экспериментальный набор, блок этапа 1 можно пропустить. Если какая-либо проверка прервётся по бюджету, это следует зафиксировать, а не изменять лимиты молча. При сравнении результатов времени и RSS не требовать побайтного совпадения: это машинозависимые величины. Состояния/оптимумы сравнивать в той же версии Python и исходников; возможные различия порядка генерации равноприоритетных элементов следует описывать. Для воспроизведения всех исходных чисел не заменять `Fraction` на float и не изменять сигнатуры, порядок задач и генераторы.

## Генерация экземпляров и параметры

Все экземпляры синтетические, с `compute_order='custom'` и последовательностью job ID, совпадающей с порядком сформированных задач; `make` задаёт начало 0 секунд и конец `p/1e6` секунд, `duration_us` восстанавливает микросекунды. `case` создаёт GPU ёмкостью `slots*width`, ширину слота `width`, скорости H2D/D2H в байтах/мкс. Числа малы намеренно. Seed фиксирован внутри соответствующего `main()`; стандартного CLI для изменения параметров нет. Точные специальные экземпляры и порядок вызовов — в самих скриптах; таблица описывает используемые серии.

| Скрипт / серия | Seed, количество | Генерация |
|---|---|---|
| `audit_exact_small.py`: RANDOM | `123`, 160 (120 ABC, 40 ABCD) | payload 1–2, ширина 2, слоты 1–min(3, число handle), 2–5 задач, 1–min(2,слоты) различных обращений, R/W/RW/RWC, Compute 0/1/2/3, скорости независимо 1/2 |
| `audit_exact_small.py`: MULTI | `456`, 60 | ABC, payload 1–3, ширина 2, 2–3 слота, 3–5 задач с одним обращением, R/W/RW/RWC, Compute 0–3, скорости 1/2; последние 30 — overrides A:1, B:3, C:2 и capacity=6 |
| `audit_exact_small.py`: специальные | детерминированные | 6 заданных примеров и отдельный `TRIPLE_EXPLICIT`, семейство роста 2–10 чанков, отрицательная длительность, несогласованный размер, нулевая W |
| `audit_exact_extensions.py`: ASTAR_RANDOM | `741`, 500 (200 ABC, 300 ABCD) | payload 1–3, ширина 3, 1–3 слота, 3–6 задач, 1–min(2,слоты) обращений, R/W/RW, Compute 1–3, скорости 1/2 |
| `audit_exact_extensions.py`: прочие | детерминированные | четыре уменьшенных примера упаковки, eager с W(A),W(B),R(A), семейство роста 2–10; дополнительный eager-контрпример из случайной серии |
| `audit_exact_budget.py` | `620`, 100 | ABC, payload 1–3, ширина 3, 1–3 слота, 3–6 задач, 1–min(2,слоты) обращений, R/W/RW, Compute 0–3, скорости 1/2; бюджеты 1,5,20,50,100; отдельный пример с бюджетами 1,5,10,20,50 |
| `audit_symmetry.py`: контрольные | детерминированные | read2/read4/read6/read8/read10, dirty_tail, mixed; четыре варианта поиска |
| `audit_symmetry.py`: random | `882`, 150 кандидатов, 122 допустимых | ABC, payload 1–4, ширина 2, 2–5 слотов, 2–5 задач, 1–2 обращения, R/W/RW/RWC; отсев по вместимости до генерации длительностей, Compute 1–3, скорости 1/2 |
| `audit_repeat.py` | детерминированные | read10, dirty_tail, mixed; 4 варианта; 1 прогрев + 7 измерений; один новый spawn-процесс на RSS каждой комбинации |
| `audit_consistency.py`: систематическая | 162 = 27×3×2 | Все тройки режимов R/W/RW, 3 последовательности имён ABA/AAB/ABB, 1 или 2 слота, payload A=1,B=2, ширина 2, Compute 1/2/1, скорости 1 |
| `audit_consistency.py`: random | `3234`, 100 | ABC, payload 1/2/2, ширина 2, 2–3 слота, 4 задачи, 1–2 обращения, R/W/RW/RWC, Compute 0–3, скорости 1/2 |
| `audit_uniform_complexity.py` | 6 графов | Ребро, путь, треугольник, цикл, звезда, K4; Independent Set перебирается, размер всех чанков L и скорость H2D L, D2H 1; подробная редукция в отчёте |
| `audit_proof_recheck.py` | 2 настоящих 3-Partition + EX-05 | [4,5,6,4,5,6] и [4,4,4,6,6,6], B=15, ширина 6, 7 слотов, скорости 1, порог 65; один повторный W/R доступ в задаче |

Независимый `reference` в `audit_exact_small.py` использует масштаб НОК знаменателей длительностей (не более 24), бюджет 300 000 различных состояний, отдельное хранение CPU/GPU-версий и проверку живости по будущим обращениям; не вызывает production splitter. Сетка точная для этих рациональных параметров; произвольные моменты между событиями представлены доступными шагами сетки. Сравнение по ней дополняет доказательство событийной нормальной формы, не заменяет его.

## Формат и интерпретация журналов

- `audit_exact_small_results.txt`: `CASE label exact reference states`; `RANDOM` — завершённые, несовпадения, бюджет, `bad_lb`, максимальное число состояний reference; `MULTI` — аналогичные агрегаты для двух серий по 30; `TRIPLE_EXPLICIT` — два оптимума и результат валидатора `(errors, peak_bytes)`; `GROWTH` — `n`, оптимум, `pushes` (без начальной записи) и `max_queue`; затем EX-01–03. Проверка LB использует float-допуск `1e-6` мкс.
- `audit_exact_extensions_results.txt`: `PARTITION` — входные веса, размер окна, порог, исходный/сеточный/A* оптимумы; `EAGER_MINIMAL` — исходный/eager/reference; `EAGER_COUNTEREXAMPLE` — параметры полного примера; `ASTAR_RANDOM` — сравнение pushes на 500 экземплярах, `ASTAR_GROWTH` — семейство read-only. Уменьшенные PARTITION не обязательно удовлетворяют строгим условиям 3-Partition.
- `audit_exact_budget_results.txt`: число проверок и распределение статусов `BUDGET`/`OPTIMAL`, затем интервал для контрольного примера. Верхняя граница вычислена формулой консервативного последовательного плана, не взята из журнала Global Planner. Оригинальный код возвращает только число или исключение, расширенный результат — прототип.
- `audit_symmetry_results.txt`: четыре массива в порядке **Dijkstra, A*, Dijkstra+Sym, A*+Sym**. Столбцы каждого массива: `optimum` (строка рационального числа мкс), `unique discovered states`, `processed current states` (включая goal), `max heap length`, `pushes` (без стартового элемента), `elapsed_ms`, `peak traced Python allocations` (байты). Последняя строка — число допустимых случайных экземпляров. Размер heap включает устаревшие записи, поэтому не равен числу уникальных состояний. Число pushes может быть больше `len(distance)-1` из-за улучшений.
- `audit_repeat_results.txt`: среда, имя экземпляра, флаги `sym astar`, медиана и диапазон семи повторов (мс), пара `rss_base_peak_KiB`. Измерения времени без `tracemalloc`; RSS в независимом дочернем процессе, оба значения — исторический максимум RSS на соответствующем этапе. Не интерпретировать разность как точную память алгоритма.
- `audit_consistency_results.txt`: число экземпляров, суммарное число состояний, проверенные переходы, число экземпляров с нарушением. Все исходящие переходы достигнутых нетерминальных состояний проверяются перед фильтрацией повторов, очередь раскрывается по Дейкстре, цель терминальна. Это исчерпывающая проверка каждого включённого малого экземпляра, не всех математически возможных входов.
- `audit_uniform_complexity_results.txt`: вершины/рёбра, `alpha`, длительность D2H, `OPT`, YES/NO-пороги. Проверено `NO_threshold < OPT <= YES_threshold`. Отношение скоростей меняется с экземпляром.
- `audit_proof_recheck_results.txt`: для настоящего YES расписание валидировано, напечатаны `(makespan, events, peak_bytes)`; NO следует из перебора исходной задачи и доказательства редукции. Оба превышают лимит 10 чанков; точный GPU-поиск не завершался и не запускался за пределами этого лимита. `DUPLICATE_ACCESS` — оптимум точной модели и ошибка валидатора при несогласованном контракте.

## Что можно и нельзя считать воспроизведённым

Скрипты/логи этапов 2–3 доступны целиком; математические доказательства приведены в основном отчёте. Этап 1 — штатные тесты и аналитические результаты, с отсутствующим оригинальным логом тестов. Результаты независимого исследователя №1 приведены как предоставленная сводка, не как собственный запуск. В исходных материалах нет полных оптимальных журналов, полученных автоматически точным поиском, нет production-реализации A*, симметрий, восстановления, CP-SAT, DP выбора жертв или точной оптимизации окна. Явные журналы отдельных свидетелей строятся только соответствующими проверочными скриптами.

Все результаты относятся к контрольной версии и малым синтетическим входам. Медианы, Python-аллокации и RSS относятся к исторической среде. На реальных трассах эффективность ещё не измерялась. Для научной публикации требуется независимая рецензия новых доказательств, а для следующего инженерного этапа — согласование EXACT-01–EXACT-11 после задач по метрикам. Никаких действий с Git при подготовке данного пакета не выполнено.
