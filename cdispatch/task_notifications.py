"""Persist opted-in task transitions with the scheduler state before delivery."""
from pathlib import Path

from .common import TERMINAL, atomic, read


def collect(state):
    for task in state['tasks'].values():
        spec = task['spec']
        if not spec.get('notify_telegram') or task.get('_history'):
            continue
        status = task['state']
        attempt = len(task.get('attempts', []))
        previous = task.get('telegram_progress', {})
        same_attempt = previous.get('attempt') == attempt
        finished = status in TERMINAL
        if finished and same_attempt and previous.get('finished') == status:
            continue
        started = same_attempt and previous.get('started')
        # A short worker may finish between two Slurm snapshots.
        if not started and (status == 'RUNNING' or (
                finished and attempt and task.get('attempt') and
                (Path(task['attempt']) / 'started.json').is_file())):
            queue(state, task, 'start', attempt)
            started = True
        if finished:
            queue(state, task, 'finish', attempt)
        if started or finished or previous:
            task['telegram_progress'] = dict(
                attempt=attempt, started=bool(started), finished=status if finished else None)


def queue(state, task, event, attempt):
    spec = task['spec']
    title = '▶️ Запуск' if event == 'start' else '🏁 Завершение · ' + task['state']
    lines = [title, str(spec['name'])[:300], 'ID ' + task['id']]
    if attempt:
        lines.append(f'Попытка {attempt}')
    if task.get('job_id'):
        lines.append('Slurm ' + str(task.get('step_id') or task['job_id']))
    if event == 'finish' and task.get('reason'):
        lines.append(str(task['reason'])[:400])
    message = spec.get('telegram_messages', {}).get(event)
    if message:
        lines.append(message)
    sequence = state.get('telegram_sequence', 0) + 1
    state['telegram_sequence'] = sequence
    state.setdefault('telegram_pending', []).append(dict(sequence=sequence, text='\n'.join(lines)))


def publish(root, state):
    # Replay after a controller restart uses the same sequence numbers.
    for item in state.get('telegram_pending', []):
        path = root / 'telegram-outbox' / f"{item['sequence']:020d}.json"
        try:
            atomic(path, item)
        except OSError:
            return
    state.pop('telegram_pending', None)


def deliver(monitor, chat):
    paths = sorted((monitor.root / 'telegram-outbox').glob('*.json'))
    for path in paths[:10]:
        item = read(path)
        if item['sequence'] > monitor.state.get('telegram_delivered', 0):
            monitor.api.call('sendMessage', chat_id=chat, text=item['text'])
            monitor.state['telegram_delivered'] = item['sequence']
            monitor.save()
        path.unlink(missing_ok=True)
    return len(paths) > 10
