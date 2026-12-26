"""Small, read-only queue summaries from a single published snapshot."""
from collections import Counter
import time

from .common import TERMINAL, atomic, read
from .monitor_cache import MONITOR_SCHEMA_VERSION
from .state_reader import JSONStream


def _row(task):
    labels = task.get('spec', {}).get('labels') or {}
    reason = str(task.get('reason') or '')
    return [task['id'], task['state'], labels.get('project'), task.get('job_id'),
            reason if len(reason) <= 160 else reason[:159] + '…']


def _version(path):
    stat = path.stat()
    return [stat.st_ino, stat.st_mtime_ns, stat.st_size]


def publish_index(root, view):
    """Called under the controller lock after replacing monitor.json."""
    data = {key: view.get(key) for key in
            ('monitor_schema_version', 'heartbeat', 'paused', 'error', 'circuit')}
    data.update(version=1, source=_version(root / 'monitor.json'),
                snapshot={'time': (view.get('snapshot') or {}).get('time')},
                rows=[_row(task) for task in view['tasks'].values()])
    atomic(root / 'brief.json', data, compact=True)


def _index(root, path):
    try:
        index = read(root / 'brief.json')
        if (isinstance(index, dict) and index.get('version') == 1
                and index.get('source') == _version(path)
                and index.get('monitor_schema_version') == MONITOR_SCHEMA_VERSION
                and isinstance(index.get('rows'), list)
                and all(isinstance(row, list) and len(row) == 5 for row in index['rows'])):
            return index
    except (OSError, ValueError):
        pass
    return None


def summary(root, config, prefix=None, project=None, state=None, limit=12):
    if not 0 <= limit <= 100:
        raise ValueError('--limit must be between 0 and 100')
    counts = Counter()
    rows = []

    def collect(tid, status, label, job_id, reason):
        if prefix is not None and not tid.startswith(prefix):
            return
        if project is not None and label != project:
            return
        if state is not None and state != status:
            return
        if state is None and prefix is None and status in TERMINAL:
            return
        counts[status] += 1
        if len(rows) < limit:
            rows.append(dict(id=tid, state=status, job_id=job_id, reason=reason))

    path = root / 'monitor.json'
    data = _index(root, path)
    if data is not None:
        for row in data['rows']:
            collect(*row)
    else:
        if not path.exists():
            path = root / 'status.json'
        try:
            with path.open(encoding='utf-8') as stream:
                data = JSONStream(stream).root(task_transform=lambda t: collect(*_row(t)),
                                               retain_accounting=False)
        except FileNotFoundError:
            path = root / 'status.json'
            data = {'error': 'No controller snapshot published'}
    if path.name == 'monitor.json' and data.get('monitor_schema_version') != MONITOR_SCHEMA_VERSION:
        raise ValueError('Unsupported monitor snapshot version')
    now = time.time()
    max_age = max(30, 3 * config.get('poll_interval', 10))
    times = [data.get('heartbeat'), (data.get('snapshot') or {}).get('time')]
    ages = [now - ts if ts else None for ts in times]
    return dict(heartbeat_age_s=round(ages[0], 1) if ages[0] is not None else None,
                slurm_age_s=round(ages[1], 1) if ages[1] is not None else None,
                stale=any(age is None or age > max_age for age in ages),
                paused=data.get('paused'), error=data.get('error'), circuit=data.get('circuit'),
                counts=dict(counts), omitted=sum(counts.values()) - len(rows), tasks=rows)
