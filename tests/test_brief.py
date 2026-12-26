import json
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from cdispatch.cli import main


class BriefTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / 'config.json').write_text('{}')
        self.tasks = {
            key: dict(id=key, state=state, spec=dict(name=key, placement=dict(policy='fast'), labels=dict(project=project)))
            for key, state, project in [('job', 'FAILED', 'example-project'), ('job-2', 'RUNNING', 'example-project'),
                                        ('other', 'QUEUED', 'paper')]}
        self.data = dict(tasks=self.tasks, heartbeat=0, snapshot=dict(time=0), paused=True,
                         error='test', circuit='test circuit')
        (self.root / 'status.json').write_text(json.dumps(self.data))

    def run_cli(self, *args):
        output = StringIO()
        with redirect_stdout(output):
            main(['--root', str(self.root), '--config', str(self.root / 'config.json'), *args])
        return json.loads(output.getvalue())

    def test_legacy_filters_and_counts(self):
        result = self.run_cli('brief', '--project', 'example-project', '--limit', '0')
        self.assertEqual(result['counts'], {'RUNNING': 1})
        self.assertEqual((result['omitted'], result['tasks']), (1, []))
        self.assertTrue(result['stale'])
        self.assertEqual(result['circuit'], 'test circuit')
        self.assertEqual(self.run_cli('brief', '--state', 'FAILED')['tasks'][0]['id'], 'job')
        self.assertEqual(self.run_cli('brief', '--prefix', 'absent')['counts'], {})

    def test_fresh_install_without_snapshot_reports_stale(self):
        (self.root / 'status.json').unlink()
        result = self.run_cli('brief')
        self.assertTrue(result['stale'])
        self.assertEqual(result['counts'], {})
        self.assertEqual(result['error'], 'No controller snapshot published')

    def test_monitor_version_and_prefix(self):
        cache = self.root / 'monitor.json'
        cache.write_text(json.dumps(dict(self.data, monitor_schema_version=2)))
        with self.assertRaisesRegex(ValueError, 'version'):
            self.run_cli('brief')
        cache.write_text(json.dumps(dict(self.data, monitor_schema_version=1)))
        result = self.run_cli('brief', '--prefix', 'job', '--limit', '1')
        self.assertEqual(result['counts'], {'FAILED': 1, 'RUNNING': 1})
        self.assertEqual(result['omitted'], 1)

    def test_forecast_exact_id_precedes_prefix_and_terminal_skips_copy(self):
        with patch('cdispatch.planning.copy.deepcopy', side_effect=AssertionError):
            self.assertEqual(self.run_cli('forecast', '--task', 'job', '--json')['reason'],
                             'task is FAILED')
        with self.assertRaisesRegex(ValueError, 'unambiguous'):
            self.run_cli('forecast', '--task', 'jo', '--json')
