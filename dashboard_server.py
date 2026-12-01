"""Local NNTile dashboard. Run from repository root: python dashboard_server.py"""
from __future__ import annotations

import json
import math
import sys
import threading
from dataclasses import asdict, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from time import perf_counter

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / 'src'))
from nntile_sim.core.activity import channel_activity
from nntile_sim.core.comparison import add_lru_speedups
from nntile_sim.core.memory import memory_profile
from nntile_sim.parser import parse_tasks
from nntile_sim.core.engine import VICTIM_POLICIES, Config
from nntile_sim.core.validation import require_valid
from nntile_sim.core.scheduling.bounds import bound_metrics, lower_bound_details
from nntile_sim.core.scheduling.planner_diagnostics import PlannerDiagnostics, journal_sha256
from nntile_sim.core.scheduling.schedule_passes import RESIDENCY_PASSES
from nntile_sim.core.scheduling.planned_schedule import H2D_PLAN_ORDERS, PLAN_VICTIM_POLICIES, LogicalPlanOptions
from nntile_sim.core.scheduling.strategies import RESIDENCY_END_MODES, STRATEGIES_BY_POLICY, Strategies
from nntile_sim.core.global_planner import schedule as global_schedule

MIB = 1024 ** 2
POLICIES = {*STRATEGIES_BY_POLICY, 'global-planner'}
LOCK = threading.Lock()


def finite_positive(value, name, upper):
    number = float(value)
    if not math.isfinite(number) or not 0 < number <= upper:
        raise ValueError(f'{name}: ожидается число от 0 до {upper}')
    return number


def requested_configurations(payload):
    # None denotes the original Global Planner.
    if 'configurations' in payload:
        items = payload['configurations']
        if 'policies' in payload or not isinstance(items, list) or not items:
            raise ValueError('Передайте непустой список configurations без поля policies')
        result = []
        for i, item in enumerate(items, 1):
            label = f'Конфигурация {i}'
            if item == {'kind': 'global-planner'}:
                result.append(None)
                continue
            if not isinstance(item, dict) or item.get('kind') != 'strategies':
                raise ValueError(f'{label}: неизвестный тип')
            h2d, victim, d2h = (item.get(key) for key in ('h2d', 'victim', 'd2h'))
            if (h2d not in ('demand', 'prefetch', 'planned')
                    or victim not in PLAN_VICTIM_POLICIES or d2h not in ('evict', 'lrp', 'plan')):
                raise ValueError(f'{label}: выберите H2D, политику вытеснения и D2H')
            sorting = item.get('sorting')
            h2d_plan_order = item.get('h2d_plan_order', 'consumer')
            if 'h2d_plan_order' in item and (h2d != 'planned' or h2d_plan_order not in H2D_PLAN_ORDERS):
                raise ValueError(f'{label}: выберите допустимый порядок для плановой H2D')
            residency_end = item.get('residency_end', 'off')
            if not isinstance(residency_end, str) or residency_end not in RESIDENCY_END_MODES:
                raise ValueError(f'{label}: неизвестное правило окончания резидентности')
            logical_plan = LogicalPlanOptions(
                prefetch_next=item.get('prefetch_next', False),
                admission_order=item.get('admission_order', 'original'),
                backward_input_order=item.get('backward_input_order', 'original'),
                reverse_loads=item.get('reverse_loads', False),
                skip_overwritten=item.get('skip_overwritten', 'auto'),
            )
            passes = item.get('passes', [])
            if not isinstance(passes, list):
                raise ValueError(f'{label}: passes должен быть упорядоченным списком преобразований')
            try:
                strategies = Strategies(h2d, victim, d2h, sorting == 'on', h2d_plan_order,
                                        residency_end_mode=residency_end, logical_plan=logical_plan,
                                        executor=item.get('executor', 'auto'), passes=tuple(passes))
            except ValueError as exc:
                raise ValueError(f'{label}: {exc}') from exc
            if d2h == 'lrp':
                if sorting not in ('off', 'on'):
                    raise ValueError(f'{label}: для LRP выберите Sorting OFF или ON')
            elif 'sorting' in item:
                raise ValueError(f'{label}: Sorting доступен только для LRP')
            result.append(strategies)
        return result

    policies = payload.get('policies')
    if not isinstance(policies, list) or not policies:
        raise ValueError('Выберите хотя бы один алгоритм')
    if any(not isinstance(policy, str) for policy in policies):
        raise ValueError('Передайте идентификаторы алгоритмов строками')
    if len(policies) != len(set(policies)):
        raise ValueError('Список алгоритмов содержит повторяющиеся идентификаторы')
    unsupported = [policy for policy in policies if policy not in POLICIES]
    if unsupported:
        raise ValueError(
            'Сервер не поддерживает режимы: ' + ', '.join(unsupported) +
            '. Обновите файлы проекта и перезапустите python dashboard_server.py.'
        )
    return [None if policy == 'global-planner' else STRATEGIES_BY_POLICY[policy] for policy in policies]


def verify_constructor_replay(tasks, config, result, report):
    replay = report['replay']
    if replay['missing']:
        return
    try:
        [strategy] = requested_configurations(replay['request'])
        candidate = strategy.run(tasks, config)
        require_valid(tasks, config, candidate)
    except (ValueError, RuntimeError, AssertionError, KeyError, IndexError) as exc:
        replay.update(status='error', reason=str(exc))
        return
    candidate_hash = journal_sha256(candidate.events)
    replay.update(constructor_makespan_us=candidate.makespan_us,
                  constructor_journal_sha256=candidate_hash)
    if candidate.makespan_us == result.makespan_us and candidate_hash == replay['journal_sha256']:
        replay['status'] = 'verified'
        return
    replay['status'] = 'mismatch'
    if len(report['passes']) != len(candidate.pass_log):
        replay['reason'] = 'Конструктор выполнил другое число проходов.'
        return
    for expected, actual in zip(report['passes'], candidate.pass_log):
        if not actual['accepted'] or expected['after_us'] != actual['after_us']:
            replay['reason'] = (f"Проход {expected['name']} не воспроизвёл исторический результат "
                                f"({actual['reason']}). {actual['detail'] or ''}").strip()
            if expected['name'] == 'improve-prefetch':
                replay['missing'].append('В конструкторе нельзя задать конкретную правку Improve Prefetch.')
            return
    for index, (expected, actual) in enumerate(zip(result.events, candidate.events), 1):
        if expected != actual:
            replay['reason'] = f'Расходится событие №{index} полного журнала.'
            return
    replay['reason'] = 'Журналы имеют разную длину или отличаются итоговым makespan.'


def run(payload):
    trace = payload.get('trace')
    allowed = {p.name: p for p in (ROOT / 'examples').glob('*.rec')}
    if trace not in allowed:
        raise ValueError('Неизвестная трасса')
    configurations = requested_configurations(payload)
    capacity = finite_positive(payload.get('capacity_mib'), 'GPU memory', 1_000_000)
    h2d = finite_positive(payload.get('h2d_gbps'), 'H2D', 100_000)
    d2h = finite_positive(payload.get('d2h_gbps'), 'D2H', 100_000)
    chunk = finite_positive(payload.get('chunk_mib'), 'Chunk', 1_000_000)
    chunk_bytes = round(chunk * MIB)
    if chunk_bytes < 1:
        raise ValueError('Размер чанка меньше одного байта')
    order = payload.get('compute_order', 'topological')
    if order not in ('topological', 'submit-time', 'trace'):
        raise ValueError('Неизвестный порядок Compute')
    tasks = parse_tasks(allowed[trace])
    if not tasks:
        raise ValueError('В трассе нет задач')
    # All cards use the same task instance. Only execution policy varies.
    instance = Config(capacity_bytes=round(capacity * MIB),
                      h2d_bytes_per_us=h2d * 1000.0, d2h_bytes_per_us=d2h * 1000.0,
                      compute_order=order, chunk_size_bytes=chunk_bytes)
    bounds = None
    results = []
    for strategies in configurations:
        global_planner = strategies is None
        reactive = not global_planner and strategies.reactive
        policy = 'global-planner' if global_planner else strategies.policy
        executor = 'pack' if global_planner else strategies.effective_executor
        cfg = replace(instance, memory_policy=f'{strategies.victim}-demand',
                      ready_prefetch=strategies.h2d == 'prefetch') if reactive else instance
        try:
            diagnostics = PlannerDiagnostics() if global_planner else None
            started = perf_counter()
            result = (global_schedule(tasks, cfg, diagnostics=diagnostics) if global_planner
                      else strategies.run(tasks, cfg))
            planner_time_s = perf_counter() - started
            h2d_count = sum(event.lane == 'H2D' for event in result.events)
            d2h_count = sum(event.lane == 'D2H' for event in result.events)
            require_valid(tasks, cfg, result)
            if result.completed_jobs != len(tasks) or result.peak_bytes > cfg.capacity_bytes:
                raise ValueError('Недопустимое или неполное расписание')
            report = diagnostics.report(trace, cfg, result) if diagnostics is not None else None
            if report is not None:
                report['replay']['request'].update(h2d_gbps=h2d, d2h_gbps=d2h)
                verify_constructor_replay(tasks, cfg, result, report)
            events = [{'lane': e.lane, 'action': e.action, 'handle': e.handle,
                       'job_id': e.job_id, 'start_us': e.start_us,
                       'end_us': e.end_us, 'used_bytes_after': e.used_bytes_after}
                      for e in result.events]
            activity = channel_activity(result.events, result.makespan_us)
            if bounds is None:
                bounds = lower_bound_details(tasks, instance)
            residency_changed = any(step['accepted'] and step['name'] in RESIDENCY_PASSES
                                    for step in result.pass_log)
            results.append({'policy': policy, 'executor': executor, 'status': 'ok', 'makespan_us': result.makespan_us,
                            'peak_bytes': result.peak_bytes, 'h2d_bytes': result.h2d_bytes,
                            'd2h_bytes': result.d2h_bytes, 'completed_jobs': result.completed_jobs,
                            **activity,
                            'validation': 'passed',
                            **asdict(bounds), **bound_metrics(bounds, result.makespan_us),
                            'prefetch_stats': result.prefetch_stats,
                            'planner_time_s': planner_time_s, 'sorting_passes': result.sorting_passes,
                            'pass_log': result.pass_log,
                            **({'planner_diagnostics': report} if report is not None else {}),
                            'h2d_count': h2d_count, 'd2h_count': d2h_count,
                            **({} if global_planner else {
                                'voluntary_residency_ends': None if residency_changed else result.voluntary_residency_ends,
                                'deficit_evictions': None if residency_changed else (
                                    sum(e.action == 'DROP' for e in result.events) - result.voluntary_residency_ends),
                            }),
                            'memory': memory_profile(tasks, cfg, result), 'events': events})
        except (ValueError, RuntimeError, AssertionError) as exc:
            results.append({'policy': policy, 'executor': executor, 'status': 'error', 'error': str(exc)})
    add_lru_speedups(results)
    return {'trace': trace, 'tasks': len(tasks), 'capacity_mib': capacity, 'chunk_mib': chunk_bytes / MIB,
            'compute_order': order, 'missing_submit_time': sum(t.submit_time is None for t in tasks),
            'results': results}


class Handler(BaseHTTPRequestHandler):
    def send_json(self, data, status=200):
        raw = json.dumps(data, ensure_ascii=False, allow_nan=False).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(raw)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == '/api/traces':
            self.send_json({'traces': sorted(p.name for p in (ROOT / 'examples').glob('*.rec'))})
        elif self.path in ('/', '/nntile-dashboard.html'):
            raw = (ROOT / 'nntile-dashboard.html').read_bytes()
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path != '/api/run':
            self.send_error(404)
            return
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if length <= 0 or length > 100_000:
                raise ValueError('Неверный размер запроса')
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict):
                raise ValueError('Ожидался JSON-объект')
            if not LOCK.acquire(blocking=False):
                self.send_json({'error': 'Симуляция уже выполняется'}, 409)
                return
            try:
                data = run(payload)
            finally:
                LOCK.release()
            self.send_json(data)
        except (ValueError, KeyError, TypeError, OSError) as exc:
            self.send_json({'error': str(exc)}, 400)
        except Exception as exc:
            self.send_json({'error': f'{type(exc).__name__}: {exc}'}, 500)


if __name__ == '__main__':
    server = ThreadingHTTPServer(('127.0.0.1', 8765), Handler)
    print('NNTile Dashboard: http://127.0.0.1:8765')
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
