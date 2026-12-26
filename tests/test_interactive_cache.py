import argparse
import contextlib
import io
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from cdispatch.cli import interactive
from cdispatch.common import atomic, read
from cdispatch.daemon import Daemon
from cdispatch.interactive_cache import publish, snapshot
from test_dispatcher import Fake, config


class InteractiveCacheTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.daemon = Daemon(self.root, config(), Fake())
        self.daemon.snapshot = {'time': time.time()}

    def task(self):
        return dict(state='PENDING', job_id='123', attempt=str(self.root/'attempt'),
                    spec=dict(kind='shared', interactive=True, labels={'project': 'interactive'}),
                    selection=dict(shared=True, nodes=['node'],
                                   profile=dict(wall_minutes=10, command=['private-command'])))

    def test_durable_reservation_is_visible_before_full_status_publication(self):
        self.daemon.state['tasks']['session'] = self.task()
        self.daemon.save()
        self.assertFalse((self.root/'status.json').exists())
        data = snapshot(self.root)
        self.assertEqual(data['tasks']['session']['job_id'], '123')
        self.assertEqual(read(self.root/'state.json')['tasks']['session']['state'], 'PENDING')
        self.assertEqual(data['snapshot']['time'], self.daemon.snapshot['time'])

    def test_failed_durable_save_cannot_publish_reservation(self):
        with patch('cdispatch.daemon.atomic', side_effect=OSError('disk full')):
            with self.assertRaises(OSError):
                self.daemon.save()
        self.assertFalse((self.root/'interactive-status.json').exists())

    def test_observer_failure_does_not_fail_acknowledged_state_save(self):
        with patch('cdispatch.interactive_cache.publish', side_effect=OSError('observer full')):
            self.daemon.save()
        self.assertTrue((self.root/'state.json').exists())
        self.assertIn('observer full', read(self.root/'interactive-cache-error.json')['error'])

    def test_cache_excludes_science_history_and_commands_but_keeps_terminal_session(self):
        self.daemon.state['tasks']['session'] = self.task()
        self.daemon.state['tasks']['science'] = dict(state='SUCCEEDED', spec={'command': ['x'*1000000]})
        self.daemon.state['tasks']['old-session'] = dict(state='FAILED', reason='expired',
                spec=dict(kind='shared', labels={'project': 'interactive'}), _history={'sha256': 'reference'})
        publish(self.root, self.daemon.state, self.daemon.snapshot, None, '123')
        data = snapshot(self.root)
        self.assertEqual(set(data['tasks']), {'session', 'old-session'})
        self.assertNotIn('private-command', json.dumps(data))
        self.assertLess((self.root/'interactive-status.json').stat().st_size, 2000)

    def test_stale_snapshot_error_and_circuit_are_preserved(self):
        self.daemon.state['circuit'] = 'unknown sbatch'
        publish(self.root, self.daemon.state, {'time': 17}, 'Slurm unavailable', '123')
        data = snapshot(self.root)
        self.assertEqual(data['snapshot']['time'], 17)
        self.assertEqual(data['error'], 'Slurm unavailable')
        self.assertEqual(data['circuit'], 'unknown sbatch')

    def test_fallback_only_when_cache_missing(self):
        atomic(self.root/'status.json', {'legacy': True})
        self.assertEqual(snapshot(self.root), {'legacy': True})
        atomic(self.root/'interactive-status.json', {'schema_version': 99})
        with self.assertRaisesRegex(ValueError, 'schema'):
            snapshot(self.root)

    def test_client_launches_from_small_durable_cache_without_parsing_old_status(self):
        (self.root/'status.json').write_text('unreadable historical snapshot')
        publish(self.root, self.daemon.state, self.daemon.snapshot, None, '123')
        attempt=self.root/'attempt';attempt.mkdir()
        args=argparse.Namespace(command=['/bin/true'],name='codex-node',priority=1000,
                               mem=1536,minutes=10,shared=True,wait=30)
        def submit(*_):
            self.daemon.state['tasks']['session'] = self.task()
            self.daemon.save()
            return 'session'
        with patch('cdispatch.cli.enqueue',side_effect=submit) as enqueue, \
             patch('cdispatch.shared_launcher.launch',return_value=0) as launch, \
             contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(interactive(self.root,config(),args),0)
        enqueue.assert_called_once()
        launch.assert_called_once_with(attempt,interactive=True)
        self.assertFalse(list((self.root/'inbox').glob('cancel-*')))


if __name__ == '__main__':
    unittest.main()
