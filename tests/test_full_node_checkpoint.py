import time
import unittest

from cdispatch.scheduler import choose, preemption_plan, reserve
from test_capacity import policy, profile, task
from test_dispatcher import snapshot


class WholeNodeCheckpointTests(unittest.TestCase):
    def fixture(self, sizes):
        snap = snapshot()
        cfg = policy()
        wanted = task('whole', [profile(128), profile(32)], urgent=True, priority=200,
                      placement={'preempt_for_cpu_capacity': True})
        workers = {}
        for i, size in enumerate(sizes):
            victim = task(f'worker-{i}', [profile(size)], priority=100, tags=['pause'])
            victim['spec']['preemptible'] = True
            sel, _ = choose(victim['spec'], snap, cfg)
            jid = str(10+i)
            reserve(snap, sel, jid, victim['id'])
            snap['jobs'][-1].update(JobState='RUNNING', NodeList='n1', RunTime='03:00:00')
            victim.update(state='RUNNING', selection=sel, job_id=jid, attempts=[{}])
            workers[victim['id']] = victim
        return wanted, workers, snap, cfg

    def test_two_64_and_four_32_fit_with_checkpoint_only(self):
        for sizes in ([64,64], [64,32,32], [32,32,32,32]):
            with self.subTest(sizes=sizes):
                wanted, workers, snap, cfg = self.fixture(sizes)
                action = preemption_plan(wanted, workers, snap, cfg)
                self.assertEqual(len(action['victims']), len(sizes))
                self.assertFalse(action['force_victims'])
                self.assertEqual(action['selection']['profile']['ranks_per_node'], 128)
                self.assertTrue(all(t['state']=='RUNNING' for t in workers.values()))
                workers['archive']={'id':'archive','state':'SUCCEEDED'}
                self.assertEqual(preemption_plan(wanted, workers, snap, cfg),action)

    def test_128_request_waits_even_with_a_32_fallback(self):
        wanted, workers, snap, cfg = self.fixture([64,32])
        self.assertIsNone(choose(wanted['spec'], snap, cfg)[0])
        self.assertEqual(preemption_plan(wanted, workers, snap, cfg)['selection']['profile']['ranks_per_node'],128)
        wanted['spec']['placement']={}
        self.assertEqual(choose(wanted['spec'], snap, cfg)[0]['profile']['ranks_per_node'],32)
        self.assertIsNone(preemption_plan(wanted, workers, snap, cfg))

    def test_untagged_external_protected_or_exhausted_job_is_never_paused(self):
        for change in ('no-tag','external','protected','budget','no-checkpoint','different-project'):
            with self.subTest(change=change):
                wanted, workers, snap, cfg = self.fixture([64,64])
                t = workers['worker-0']
                if change=='no-tag':
                    t['spec']['tags']=[]
                elif change=='external':
                    snap['jobs'][0]['UserId']='outside'
                elif change=='protected':
                    t['spec']['protected']=True
                elif change=='budget':
                    t['spec']['max_attempts']=1
                elif change=='no-checkpoint':
                    t['spec']['preemptible']=False
                else:
                    t['spec']['labels']['project']='different'
                self.assertIsNone(preemption_plan(wanted, workers, snap, cfg))

    def test_natural_release_soon_or_unrelated_blocker_avoids_pause(self):
        wanted, workers, snap, cfg = self.fixture([64,64])
        cfg['_capacity_claims']={'n1':dict(gpu=False,workdir=wanted['spec']['workdir'],
                                         ready_at=snap['time']+120,cpus=128)}
        self.assertIsNone(preemption_plan(wanted, workers, snap, cfg))
        wanted, workers, snap, cfg = self.fixture([64,32])
        snap['nodes'][0]['CPUAlloc']='128'
        snap['jobs'].append(dict(JobId='outside',JobState='RUNNING',
                                 UserId='other',NodeList='n1',AllocTRES='cpu=32,mem=1G,node=1'))
        self.assertIsNone(preemption_plan(wanted, workers, snap, cfg))
