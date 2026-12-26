import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from cdispatch.cli import main
from cdispatch.client import Client, DispatcherUnavailable, RequestRejected
from cdispatch.common import atomic
from cdispatch.planning import forecast, forecast_snapshot
from cdispatch.state_reader import task_records
from test_dispatcher import config, snapshot, spec


class CacheTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cfg = config()
        atomic(self.root/'config.json', self.cfg)
        self.spec = spec(depends_on=['done'])
        self.data = dict(heartbeat=1000, snapshot=dict(snapshot(), time=1000), tasks={
            tid: dict(id=tid, state=state, spec=spec(name=tid), created=1, attempts=[])
            for tid, state in [('done-1','FAILED'), ('done-2','FAILED'), ('done','SUCCEEDED')]})
        atomic(self.root/'status.json', self.data)
        self.argv = ['--root', str(self.root), '--config', str(self.root/'config.json')]

    def cli(self, *args):
        output = StringIO()
        with redirect_stdout(output):
            main(self.argv + list(args))
        return output.getvalue()

    def test_selected_records_and_ambiguity(self):
        self.assertEqual(len(task_records(self.root,'don',True)['tasks']),2)
        self.assertEqual(json.loads(self.cli('show','done')),self.data['tasks']['done'])
        with self.assertRaisesRegex(ValueError,'unambiguous'):
            self.cli('cancel','don')
        self.assertFalse((self.root/'inbox').exists())
        with self.assertRaisesRegex(ValueError,'No application log'):
            self.cli('logs','done')

    def test_status_and_client(self):
        self.assertEqual(json.loads(self.cli('status','--json')),self.data)
        self.assertEqual(Client(self.root).status('done'),self.data['tasks']['done'])
        with self.assertRaises(DispatcherUnavailable):
            Client(self.root).status('done',fresh=True)
        atomic(self.root/'receipts/submit-missing.json',dict(ok=False,error='rejected'))
        with self.assertRaises(RequestRejected):Client(self.root).status('missing')
        (self.root/'status.json').write_text('{}invalid')
        with self.assertRaises(ValueError):self.cli('status','--json')

    def test_plans_match_when_reusing_one_snapshot(self):
        for i in range(2):atomic(self.root/str(i),dict(self.spec,name=str(i)))
        paths=[str(self.root/str(i)) for i in range(2)]
        with patch('time.time',return_value=1000), patch('cdispatch.planning.forecast_snapshot',wraps=forecast_snapshot) as reads:
            output=json.loads(self.cli('plan',*paths,'--json'))
            self.assertEqual(reads.call_count,1)
            for i,(entry,path) in enumerate(zip(output,paths)):
                self.assertEqual(entry['spec'],path)
                self.assertEqual(entry['forecast'],forecast(dict(self.spec,name=str(i)),self.data,self.cfg))
            self.assertTrue(output[0]['forecast']['would_submit'])

    def test_events_are_independent_of_status(self):
        (self.root/'status.json').write_text('invalid')
        (self.root/'events.jsonl').write_text('one\ntwo\nthree\n')
        args=[sys.executable,'-m','cdispatch.cli',*self.argv,'events']
        self.assertEqual(subprocess.check_output(args+['--tail','2'],text=True),'two\nthree\n')
        self.assertEqual(subprocess.check_output(args+['--tail','0'],text=True),'')
        self.assertEqual(self.cli('events'),'one\ntwo\nthree\n\n')

    def test_launcher_uses_own_installation_and_callers_relative_paths(self):
        shadow=self.root/'cdispatch'
        shadow.mkdir()
        (shadow/'__init__.py').write_text('')
        launcher=Path(__file__).resolve().parents[1]/'cdispatch-run'
        out=subprocess.check_output([str(launcher),'--root','.','--config','config.json',
                                     'show','done'],cwd=self.root,text=True)
        self.assertEqual(json.loads(out),self.data['tasks']['done'])

    def test_profile_help_and_library_override(self):
        launcher=Path(__file__).resolve().parents[1]/'cdispatch-run'
        help_text=subprocess.check_output([str(launcher),'profiles','--help'],text=True)
        for name in ('search','show','build','pinning-check','--library'):
            self.assertIn(name,help_text)
        self.assertEqual(json.loads(self.cli('profiles','--library',str(self.root),
                                             'search','--json')),[])
