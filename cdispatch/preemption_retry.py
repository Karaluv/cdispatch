"""Requeue opted-in batch jobs after confirmed Slurm preemption."""

from .common import TERMINAL


def was_preempted(task):
    raw = (task.get('accounting') or {}).get('state', '')
    return raw.partition(' ')[0].rstrip('+') == 'PREEMPTED'


def can_retry(task):
    spec = task['spec']
    return (
        task['state'] == 'FAILED'
        and was_preempted(task)
        and not task.get('cancel_requested')
        and spec.get('retry_on_preemption')
        and spec.get('restart_from_scratch_safe')
        and len(task['attempts']) < spec['max_attempts']
    )


def requeue(daemon, task):
    if not can_retry(task):
        return
    task['state'] = 'QUEUED'
    task['reason'] = 'Slurm preemption retry'
    daemon.event(task['id'], 'PREEMPTION_RETRY', job_id=task.get('job_id'))
    restore_dependents(daemon, task['id'])


def restore_dependents(daemon, task_id):
    tasks = daemon.state['tasks']
    pending = {task_id}
    while pending:
        restored = set()
        for tid, child in tasks.items():
            if (child['state'] != 'BLOCKED' or child.get('cancel_requested')
                    or child.get('manual_hold')
                    or child.get('reason') != 'dependency did not pass application validation'):
                continue
            deps = child['spec']['depends_on']
            if not pending.intersection(deps):
                continue
            if any(dep not in tasks or tasks[dep]['state'] in TERMINAL - {'SUCCEEDED'} for dep in deps):
                continue
            if daemon.history:
                child = tasks[tid] = daemon.history.load(child)
            child['state'] = 'QUEUED'
            child['reason'] = 'dependencies'
            daemon.event(tid, 'PREEMPTION_DEPENDENCY_RESTORED')
            restored.add(tid)
        pending = restored
