import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cdispatch.common import atomic, enqueue, request
from cdispatch.daemon import Daemon
from cdispatch.telegram import Monitor, TelegramError
from test_dispatcher import Fake, config, spec
from test_monitor import API


class TaskNotifications(unittest.TestCase):
    def test_delivery_across_restarts_and_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            settings = dict(state_file=str(root / 'bot.json'), chat_id=12,
                            allowed_user_ids=[12], notifications=False)
            api = API()
            daemon = Daemon(root, config(), Fake())
            enqueue(root, spec(notify_telegram=True, restart_from_scratch_safe=True,
                               max_attempts=2, telegram_messages=dict(start='Начало', finish='Итог')), 'job')
            enqueue(root, spec(), 'quiet')
            enqueue(root, spec(notify_telegram=True), 'cancel')
            enqueue(root, spec(notify_telegram=True), 'short')
            daemon.ingest()
            tasks = daemon.state['tasks']
            tasks['job'].update(state='RUNNING', attempts=[dict(number=1)], job_id='123')
            tasks['quiet'].update(state='RUNNING')
            daemon.save()
            bot = Monitor(root, settings, api)
            with patch.object(api, 'call', side_effect=TelegramError('offline')):
                with self.assertRaises(TelegramError):
                    bot.notify()
            bot.notify()
            daemon = Daemon(root, config(), Fake())
            tasks = daemon.state['tasks']
            tasks['job'].update(state='FAILED', reason='error')
            tasks['cancel'].update(state='CANCELLED')
            atomic(root / 'short' / 'started.json', {})
            tasks['short'].update(state='SUCCEEDED', attempt=str(root / 'short'), attempts=[dict(number=1)])
            daemon.save()
            bot = Monitor(root, settings, api)
            bot.notify()
            daemon = Daemon(root, config(), Fake())
            daemon.save()
            bot.notify()
            texts = [payload['text'] for _, payload in api.calls]
            self.assertEqual(len(texts), 5)
            self.assertIn('Начало', texts[0])
            self.assertIn('Итог', texts[1])
            self.assertIn('CANCELLED', texts[2])
            self.assertIn('Запуск', texts[3])
            self.assertIn('SUCCEEDED', texts[4])
            request(root, 'retry', 'job')
            daemon.ingest()
            job = daemon.state['tasks']['job']
            self.assertEqual(job['state'], 'QUEUED')
            job.update(state='RUNNING', attempts=[dict(number=1), dict(number=2)])
            daemon.save()
            bot.notify()
            self.assertEqual(len(api.calls), 6)
            self.assertIn('Попытка 2', api.calls[-1][1]['text'])
