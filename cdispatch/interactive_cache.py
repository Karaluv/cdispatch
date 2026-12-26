"""Small admission observations published only after durable controller saves."""
from pathlib import Path
import time

from .common import atomic, read


def publish(root, state, snapshot, error, service_job_id):
    tasks = {}
    for tid, task in state['tasks'].items():
        spec = task.get('spec', {})
        if not (spec.get('interactive') or spec.get('kind') == 'interactive'
                or spec.get('labels', {}).get('project') == 'interactive'):
            continue
        item = {key: task[key] for key in ('state', 'reason', 'attempt', 'job_id') if key in task}
        selection = task.get('selection')
        if selection:
            item['selection'] = {key: selection[key] for key in ('shared', 'nodes') if key in selection}
            item['selection']['profile'] = {'wall_minutes': selection.get('profile', {}).get('wall_minutes')}
        tasks[tid] = item
    atomic(Path(root)/'interactive-status.json', dict(
        schema_version=1, heartbeat=time.time(), service_job_id=service_job_id,
        snapshot={'time': (snapshot or {}).get('time', 0)},
        error=error, circuit=state.get('circuit'), paused=state.get('paused', False), tasks=tasks))


def snapshot(root):
    """Legacy fallback supports rollout; a bad/new cache never falls back silently."""
    root = Path(root)
    data = read(root/'interactive-status.json')
    if data is None:
        return read(root/'status.json', {})
    if data.get('schema_version') != 1:
        raise ValueError('Unsupported interactive cache schema')
    return data
