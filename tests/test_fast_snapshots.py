import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from cdispatch.brief import publish_index, summary
from cdispatch.cli import main
from cdispatch.common import atomic, read
from cdispatch.daemon import Daemon
from cdispatch.shared_launcher import launch
from cdispatch.state_reader import read_scheduler_state
from test_dispatcher import Fake, config, spec


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cfg = self.root / "config.json"
        atomic(self.cfg, config())
        self.daemon = Daemon(self.root, config(), Fake())

    def test_round_trip_large_records_and_failure_atomicity(self):
        path = self.root / 'state.json'
        data = dict(tasks={'one': {'id': 'one', 'full': 'Ж"\n' * 30000},
                           'two': {'id': 'two', 'full': [True, None]}},
                    accounting=[dict(exit_code='0:0')], events=[dict(time=123.456)] * 3000,
                    plan=None, custom=[1, 2, '日本語'])
        atomic(path, data, snapshot=True)
        self.assertEqual(read(path), data)
        state = read_scheduler_state(path)
        self.assertEqual(state, data)
        self.assertIs(next(iter(state['tasks']['one'])), next(iter(state['tasks']['two'])))
        with self.assertRaises(ValueError):
            atomic(path, dict(data, bad=float('nan')), snapshot=True)
        self.assertEqual(read(path), data)
        self.assertFalse(list(self.root.glob('.state.json.*')))

    def test_idle_tick_saves_once_and_cancel_requires_durable_intent(self):
        d = self.daemon
        with patch.object(d, 'save', wraps=d.save) as save:
            d.tick()
            save.assert_called_once()
        d.state['tasks']['busy'] = dict(id='busy', state='RUNNING', job_id='1',
                                       spec=spec(), user='alice', cancel_requested=True)
        with patch.object(d, 'save', side_effect=OSError), self.assertRaises(OSError):
            d.maintain_lifecycle()
        self.assertEqual(d.slurm.calls, [])

    def test_observer_failure_does_not_change_controller_health(self):
        with patch('cdispatch.brief.publish_index', side_effect=OSError('full')):
            self.daemon.tick()
        self.assertTrue((self.root / 'brief-error.json').exists())
        self.assertIsNone(summary(self.root, {})['error'])
        self.daemon.tick()
        self.assertFalse((self.root / 'brief-error.json').exists())

    def test_index_matches_filters_and_falls_back_after_replacement_or_damage(self):
        tasks = {k:dict(id=k, state=v, spec=spec(), reason='ю'*170, job_id='9')
                 for k, v in [('a','FAILED'), ('ab','RUNNING'), ('c','QUEUED')]}
        path = self.root / 'monitor.json'
        data = dict(heartbeat=95, snapshot=dict(time=93), paused=True, error='x',
                    circuit='halt', monitor_schema_version=1, tasks=tasks)
        atomic(path, data, snapshot=True)
        queries = [{}, dict(prefix='a', limit=1), dict(state='FAILED'),
                   dict(project='example-project', limit=0), dict(project='other')]
        with patch('time.time', return_value=100):
            expected = [summary(self.root, {}, **kw) for kw in queries]
            publish_index(self.root, data)
            with patch('cdispatch.brief.JSONStream', side_effect=AssertionError):
                self.assertEqual([summary(self.root, {}, **kw) for kw in queries], expected)
            self.assertNotIn('validate_command', (self.root/'brief.json').read_text())
            atomic(path, dict(data, tasks={}))
            self.assertEqual(summary(self.root, {})['counts'], {})
            (self.root/'brief.json').write_text('broken')
            self.assertEqual(summary(self.root, {})['counts'], {})

    def submit(self, task, *args):
        path = self.root / 'task.json'
        atomic(path, task)
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            main(['--root', str(self.root), '--config', str(self.cfg), 'submit', str(path), '--wait-decision', '0', *args])
        return out.getvalue().splitlines()[0], err.getvalue()

    def test_submit_uses_declared_key_and_warns_on_explicit_override(self):
        task = spec(id='named')
        self.assertEqual(self.submit(task), ('named', ''))
        self.assertEqual(self.submit(task), ('named', ''))
        key, err = self.submit(task, '--id', 'override')
        self.assertEqual(key, 'override')
        self.assertIn('named', err)
        self.assertTrue((self.root/'inbox/submit-override.json').exists())
        self.assertEqual(len(self.submit(spec())[0]), 32)

    def test_invalid_key_never_spooled(self):
        for key in ('', None, '../unsafe'):
            with self.assertRaises(ValueError):
                self.submit(spec(id=key))
        self.assertFalse(list((self.root/'inbox').iterdir()))

    def test_prefix_union_counts_overlaps_once(self):
        tasks = {k:dict(id=k, state='FAILED', spec=spec()) for k in ('a', 'ab', 'b', 'c')}
        atomic(self.root/'status.json', dict(tasks=tasks))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            main(['--root', str(self.root), '--config', str(self.cfg), 'brief', '--prefix', 'a', '--prefix', 'ab', '--prefix', 'b'])
        self.assertEqual(json.loads(out.getvalue())['counts'], {'FAILED': 3})

    def test_pending_submit_skips_old_status_and_reports_rejection(self):
        path = self.root/'task.json'
        atomic(path, spec(id='named'))
        atomic(self.root/'status.json', dict(tasks={}))
        def reject(_):
            atomic(self.root/'receipts/submit-named.json', dict(ok=False, error='rejected'))
            (self.root/'inbox/submit-named.json').unlink()
        with patch('cdispatch.cli.time.sleep', side_effect=reject), \
             patch('cdispatch.cli.task_records', side_effect=AssertionError), \
             contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, 'rejected'):
            main(['--root', str(self.root), '--config', str(self.cfg), 'submit', str(path)])

    def test_shared_lease_is_throttled_but_completion_is_immediate(self):
        with patch('cdispatch.shared_launcher.subprocess.Popen') as popen, \
             patch('cdispatch.shared_launcher.step_command', return_value=['true']), \
             patch('cdispatch.shared_launcher.time.sleep'), \
             patch('cdispatch.shared_launcher.time.monotonic', side_effect=[0,0,1,9,10,10]), \
             patch('cdispatch.shared_launcher.atomic', wraps=atomic) as writes:
            popen.return_value.poll.side_effect = [None]*4 + [0,0]
            popen.return_value.returncode = 0
            self.assertEqual(launch(self.root, interactive=True), 0)
        self.assertEqual(sum(call.args[0].name == 'client.json' for call in writes.call_args_list), 3)
        self.assertTrue(read(self.root/'client.json')['finished'])
