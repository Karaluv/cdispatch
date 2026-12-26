import time
from datetime import datetime
import unittest
from cdispatch.limits import report
from cdispatch.presentation import status, free
from cdispatch.scheduler import choose
from test_dispatcher import config,spec,snapshot

class CpuWindows(unittest.TestCase):
    def setUp(self):
        self.c=config()
        self.c['capacity_policy']={'planned_cpu_tasks':{'cpu':['ok']}}
        self.s=snapshot()
        self.s['nodes'][0]['State']='MIXED+PLANNED'
        self.s['queue_jobs']=[dict(JobState='PENDING',SchedNodeList='n1',StartTime=datetime.fromtimestamp(time.time()+1800).isoformat())]
    def test_scoped(self):
        t=spec(placement={'allow_planned_backfill':False})
        t['id']='other'
        self.assertIsNone(choose(t,self.s,self.c)[0])
        t['id']='ok'
        self.assertTrue(choose(t,self.s,self.c)[0])
        self.assertFalse(t['placement']['allow_planned_backfill'])
        t['profiles'][0]['wall_minutes']=29
        self.assertIsNone(choose(t,self.s,self.c)[0])
        t['profiles'][0]['wall_minutes']=10
        self.s['time']=time.time()-301
        self.assertIsNone(choose(t,self.s,self.c)[0])
    def test_report(self):
        data=dict(snapshot=self.s,physical_capacity=report(self.s,self.c)['physical_pool'])
        self.assertEqual(free(data)[0],0)
        self.assertIn('n1 · 128 CPU',status(data))
        self.s['queue_jobs'][0]['StartTime']='Unknown'
        self.assertIn('окно не подтверждено',status(data))
        self.s['nodes'][0]['State']+='+DRAIN'
        data['physical_capacity']=report(self.s,self.c)['physical_pool']
        self.assertNotIn('n1 ·',status(data))
