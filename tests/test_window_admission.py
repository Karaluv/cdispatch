import copy
from datetime import datetime
import tempfile
import time
import unittest
from unittest.mock import patch
from pathlib import Path
from cdispatch.admission_drain import submit_plan
from cdispatch.daemon import Daemon
from cdispatch.common import read
from cdispatch.scheduler import choose
from cdispatch.presentation import status
from test_dispatcher import Fake, config, spec, snapshot


class TimedAdmission(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.cfg=config()
        self.policy=self.cfg['capacity_policy']={'automatic_cpu_backfill':True}
        self.s=snapshot()
        self.s['nodes'][0]['State']='MIXED+PLANNED'
        self.s['queue_jobs']=[dict(JobId='91',JobState='PENDING',SchedNodeList='n1',
            StartTime=datetime.fromtimestamp(time.time()+1800).isoformat())]
        self.spec=spec(group='campaign',workdir=str(self.root),
                       labels={'project': 'example-project'})
        self.backend=Fake()
        self.backend.snap=copy.deepcopy(self.s)
        self.d=Daemon(self.root,self.cfg,self.backend)
        self.d.snapshot=self.s
        self.task=dict(id='test',state='QUEUED',spec=self.spec,created=0,attempts=[])
        self.d.state['tasks']['test']=self.task

    def select(self):
        return choose(self.spec,self.s,self.cfg)[0]

    def test_default_opt_out_experiment_and_unknown_time(self):
        self.assertEqual(self.select()['backfill']['policy'],'automatic-cpu')
        self.spec['placement']={'allow_planned_backfill':False}
        self.assertIsNone(self.select())
        del self.spec['placement']
        self.spec['experimental']=True
        self.assertIsNone(self.select())
        self.spec['experimental']=False
        self.s['queue_jobs'][0]['StartTime']='Unknown'
        self.assertIsNone(self.select())

    def test_campaign_match_preserves_shape_and_user_limits(self):
        self.spec['placement']={'allow_planned_backfill':False}
        original=copy.deepcopy(self.spec)
        rule=dict(group='campaign',labels=dict(project='example-project'),profiles={'cpu':'cpu64'},
                  shape=dict(wall_minutes=10,threads=4))
        self.policy['planned_cpu_rules']=[rule]
        self.assertIsNone(self.select())
        rule['override_disabled']=True
        self.assertEqual(self.select()['backfill']['policy'],'campaign-cpu')
        self.assertEqual(self.spec,original)
        rule['group']='other'
        self.assertIsNone(self.select())
        rule['group']='campaign'
        rule['shape']['threads']=1
        self.assertIsNone(self.select())
        rule['shape']['threads']=4
        self.cfg['users']['alice']['limits']['jobs']=0
        self.assertIsNone(self.select())

    def test_first_host_fails_recheck(self):
        self.backend.snap['nodes'][0]['State']='DOWN'
        submit_plan(self.d,[('test',self.select())])
        self.assertEqual(self.backend.calls,[])
        self.assertEqual(self.task['state'],'QUEUED')
        self.assertEqual(self.d.state['events'][-1]['kind'],'BACKFILL_DEFERRED')

    def test_stale_after_intent_does_not_spend_attempt(self):
        selected=self.select()
        with patch.object(self.d,'save',side_effect=lambda:self.s.update(time=time.time()-60)):
            self.d.submit(self.task,selected)
        self.assertEqual(self.backend.calls,[])
        self.assertEqual(self.task['state'],'QUEUED')
        self.assertEqual(self.task['attempts'],[])
        self.assertEqual(self.d.state['events'][-1]['kind'],'BACKFILL_DEFERRED')

    def test_success_preserves_profile(self):
        submit_plan(self.d,[('test',self.select())])
        self.assertEqual(self.task['state'],'PENDING')
        self.assertEqual(self.backend.calls[0]['profile']['wall_minutes'],10)
        self.assertEqual(self.backend.calls[0]['nodes'],['n1'])

    def test_ambiguous_submission(self):
        with patch.object(self.backend,'submit',side_effect=TimeoutError):
            submit_plan(self.d,[('test',self.select())])
        self.assertEqual(self.task['state'],'SUBMIT_UNKNOWN')
        self.assertEqual(len(self.task['attempts']),1)
        self.assertTrue(read(self.root/'state.json')['circuit'])

    def test_resources_breakdown(self):
        self.s['nodes'][0]['State']='MIXED'
        self.s['nodes'][0]['CPUAlloc']='101'
        data=dict(snapshot=self.s,user_limits={'alice':dict(jobs=5)},
            tasks={i:dict(state=state,reason='dependencies') for i,state in
                   enumerate(['QUEUED','HELD','HELD','PAUSED'])})
        result=status(data)
        for word in ('27 CPU','alice 0/5','В очереди: 1','зависимостей: 1','HELD: 2','PAUSED: 1'):
            self.assertIn(word,result)
