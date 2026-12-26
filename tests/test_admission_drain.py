"""Fast GPU completions must not starve the already-admitted CPU plan tail."""
import copy,tempfile,time,unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from cdispatch.admission_drain import submit_plan,pending_overlay
from cdispatch.scheduler import reserve
from test_dispatcher import config,spec,node

class DrainTests(unittest.TestCase):
 def fixture(self):
  tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup);root=Path(tmp.name);(root/'inbox').mkdir()
  cfg=config();cfg['submit_interval']=10;cfg['max_pending']=3;cfg['users']['alice']['limits']['jobs']=10;cfg['pool_limits']['jobs']=19
  gpu=spec(profiles=[dict(name='g1',partition='gpu',ranks_per_node=1,threads=2,mem_mib=8000,wall_minutes=10,gpus_per_node=1,gpu_type='a100')],priority=550)
  cpu=spec(priority=400)
  snap=dict(nodes=[node(name='cpu1',cpus=128),node(name='gpu1',part='gpu',cpus=32,Gres='gpu:a100:2')],partitions={x:dict(State='UP',MaxTime='1-00:00:00') for x in ['cpu','gpu']},jobs=[],time=1000.)
  tasks={k:dict(id=k,state='QUEUED',created=0,spec=copy.deepcopy(s)) for k,s in [('g1',gpu),('g2',gpu),('cpu',cpu)]}
  for key,t in tasks.items():t['spec']['workdir']='/tmp/drain-test-'+key
  def sel(key):
   s=tasks[key]['spec'];p=s['profiles'][0];return dict(user='alice',account='lab',qos='normal',profile=copy.deepcopy(p),nodes=['cpu1' if key=='cpu' else 'gpu1'],mem_mib=p['mem_mib'])
  plan=[(k,sel(k)) for k in ['g1','g2','cpu']];clock=[1000.];calls=[];events=[]
  d=SimpleNamespace(root=root,config=cfg,state=dict(tasks=tasks,last_submit=0),snapshot=copy.deepcopy(snap),stop=False,error=None)
  d.slurm=SimpleNamespace(snapshot=lambda:copy.deepcopy(snap));d.reconcile=lambda:None;d.event=lambda tid,kind,**kw:events.append((tid,kind,kw))
  def submit(t,s):
   calls.append((t['id'],clock[0],copy.deepcopy(s)));jid=str(100+len(calls));t.update(state='PENDING',job_id=jid,job_name=t['id'],selection=copy.deepcopy(s));d.state['last_submit']=clock[0];reserve(d.snapshot,s,jid,t['id'])
  d.submit=submit
  fake=SimpleNamespace(time=lambda:clock[0],monotonic=lambda:clock[0],sleep=lambda seconds:clock.__setitem__(0,clock[0]+seconds))
  return d,plan,clock,calls,events,fake,snap
 def test_executes_two_gpu_then_cpu_without_violating_interval(self):
  d,p,c,calls,events,fake,snap=self.fixture()
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p)
  self.assertEqual([x[0] for x in calls],['g1','g2','cpu']);self.assertEqual([x[1] for x in calls],[1000.,1010.,1020.]);self.assertEqual(len(d.snapshot['jobs']),3)
 def test_ambiguous_submission_stops_before_any_other_job(self):
  d,p,c,calls,e,fake,snap=self.fixture()
  def ambiguous(t,s):calls.append(t['id']);t['state']='SUBMIT_UNKNOWN';d.state['circuit']='ambiguous sbatch'
  d.submit=ambiguous
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p)
  self.assertEqual(calls,['g1'])
 def test_fresh_snapshot_failure_stops_followups(self):
  d,p,c,calls,e,fake,snap=self.fixture();d.slurm.snapshot=lambda:(_ for _ in ()).throw(RuntimeError('unreachable'))
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p)
  self.assertEqual(len(calls),1);self.assertEqual(d.error,'unreachable')
 def test_new_node_failure_is_rechecked_before_second_submit(self):
  d,p,c,calls,e,fake,snap=self.fixture();snap['nodes'][1]['State']='DOWN'
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p)
  self.assertEqual(len(calls),1);self.assertEqual(e[-1][1],'PLAN_FOLLOWUP_DEFERRED')
 def test_fresh_user_quota_blocks_followup(self):
  d,p,c,calls,e,fake,snap=self.fixture();d.config['users']['alice']['limits']['jobs']=1
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p)
  self.assertEqual(len(calls),1)
 def test_pending_overlay_replaces_accounting_without_double_count(self):
  d,p,c,calls,e,fake,snap=self.fixture();d.submit(d.state['tasks']['g1'],p[0][1]);s=copy.deepcopy(snap);s['jobs']=[dict(JobId='101',JobState='PENDING')];pending_overlay(d,s)
  self.assertEqual(len(s['jobs']),1);self.assertEqual(s['jobs'][0]['JobId'],'101');self.assertEqual(int(s['nodes'][1]['CPUAlloc']),2)
 def test_actual_running_job_is_not_reserved_twice(self):
  d,p,c,calls,e,fake,snap=self.fixture();d.submit(d.state['tasks']['g1'],p[0][1]);s=copy.deepcopy(snap);s['jobs']=[dict(JobId='101',JobState='RUNNING')];s['nodes'][1]['CPUAlloc']='2';pending_overlay(d,s)
  self.assertEqual(int(s['nodes'][1]['CPUAlloc']),2)
 def test_pending_operator_control_defers_after_first_job(self):
  d,p,c,calls,e,fake,snap=self.fixture();(d.root/'inbox'/'cancel-token.json').write_text('{}')
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p)
  self.assertEqual(len(calls),1)
 def test_reconciled_circuit_blocks_followup(self):
  d,p,c,calls,e,fake,snap=self.fixture();d.reconcile=lambda:d.state.update(circuit='OOM')
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p)
  self.assertEqual(len(calls),1)
 def test_reconciled_parent_end_blocks_child(self):
  d,p,c,calls,e,fake,snap=self.fixture();d.state['tasks']['parent']=dict(id='parent',state='RUNNING',spec=spec());d.state['tasks']['g2']['spec']['parent']='parent'
  d.reconcile=lambda:d.state['tasks']['parent'].update(state='FAILED')
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p)
  self.assertEqual(len(calls),1)
 def test_graceful_reload_stops_without_next_allocation(self):
  d,p,c,calls,e,fake,snap=self.fixture();original=d.submit
  def stop(t,s):original(t,s);d.stop=True
  d.submit=stop
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p)
  self.assertEqual(len(calls),1)
 def test_bound_does_not_run_unlimited_plan(self):
  d,p,c,calls,e,fake,snap=self.fixture()
  with patch('cdispatch.admission_drain.time',fake):submit_plan(d,p+p)
  self.assertEqual(len(calls),3)
if __name__=='__main__':unittest.main()
