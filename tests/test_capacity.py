from datetime import datetime
import unittest

from cdispatch.capacity import automatic_displacement_allowed, reservation_config
from cdispatch.plugins import prepare_spec
from cdispatch.scheduler import choose, queue_plan
from test_dispatcher import config, node, snapshot, spec


def policy():
    c = config()
    c['capacity_policy'] = dict(
        pack_small_cpu=True, largest_cpu_first=True,
        gpu_order=['gpu-fast', 'gpu-mid', 'gpu-basic'],
        lookahead_seconds=7200, protect_running_seconds=7200,
        cpu_reservations_per_size={'64': 1, '128': 1}, full_node_cpu_counts=[128],
        gpu_headroom={'default': [4, 16384], 'gpu-fast': [4, 65536]},
    )
    return c


def profile(cpus, wall=60, gpu=None, mem=100000):
    result = dict(name=gpu or f'cpu{cpus}', partition='gpu' if gpu else 'cpu',
                  ranks_per_node=cpus, threads=1, mem_mib=mem, wall_minutes=wall)
    if gpu:
        result.update(gpu_type=gpu, gpus_per_node=1)
    return result


def task(name, profiles, **kwargs):
    return dict(id=name, spec=spec(workdir='/tmp/' + name, profiles=profiles, **kwargs),
                created=1, state='QUEUED')


def slurm_time(epoch):
    return datetime.fromtimestamp(epoch).isoformat()


class CapacityTests(unittest.TestCase):
    def test_idle_gpu_protection_accounts_for_cpu_and_memory(self):
        c = policy()
        snap = snapshot()
        h200 = node('h200', 'cpu,gpu', Gres='gpu:gpu-fast:4', CPUAlloc='96', AllocMem='300000')
        snap['nodes'] = [h200]
        workload = task('cpu', [profile(32)], placement={'avoid_gpu_nodes': False})['spec']
        self.assertIn('reserved for free GPUs', choose(workload, snap, c)[1])
        h200.update(CPUAlloc='80', AllocMem='700000')
        self.assertIn('reserved for free GPUs', choose(workload, snap, c)[1])
        self.assertEqual(choose(task('gpu', [profile(4, gpu='gpu-fast', mem=65536)])['spec'],
                                snap, c)[0]['nodes'], ['h200'])
        h200['AllocTRES'] = 'gres/gpu=4'
        self.assertEqual(choose(workload, snap, c)[0]['nodes'], ['h200'])

    def test_gpu_and_cpu_preference(self):
        c = policy()
        snap = snapshot()
        snap['nodes'] += [node(gpu, 'gpu', Gres='gpu:' + gpu + ':1')
                          for gpu in ('gpu-basic', 'gpu-mid', 'gpu-fast')]
        for preferred in ('gpu-fast', 'gpu-mid', 'gpu-basic'):
            s = task('gpu', [profile(4, gpu=gpu) for gpu in ('gpu-basic', 'gpu-mid', 'gpu-fast')])['spec']
            self.assertEqual(choose(s, snap, c)[0]['profile']['gpu_type'], preferred)
            next(n for n in snap['nodes'] if n['NodeName'] == preferred)['State'] = 'DRAIN'
        for cpus, occupied in ((128, 0), (64, 64), (32, 96)):
            snap['nodes'][0]['CPUAlloc'] = str(occupied)
            s = task('cpu', [profile(32), profile(64), profile(128)])
            self.assertEqual(queue_plan([s], snap, c)[0][0][1]['profile']['ranks_per_node'], cpus)

    def test_small_job_prefers_fragmented_cpu_node(self):
        snap = snapshot()
        snap['nodes'].append(node('n2', CPUAlloc='96'))
        c = policy()
        c['node_cost'] = {'n1': 1, 'n2': 40}
        self.assertEqual(choose(task('small', [profile(32)])['spec'], snap, c)[0]['nodes'],
                         ['n2'])

    def test_short_backfill_and_large_cpu_reservations(self):
        for large in (64, 128):
            with self.subTest(large=large):
                snap = snapshot()
                snap['nodes'] = [node(cpus=large, CPUAlloc='32', AllocMem='100000')]
                snap['limit_jobs'] = [dict(JobId='1', JobState='RUNNING', NodeList='n1',
                                           EndTime=slurm_time(snap['time'] + 1800),
                                           AllocTRES='cpu=32,mem=100000M')]
                wanted = task('large', [profile(large)])
                long = task('long', [profile(32)])
                short = task('short', [profile(32, wall=5)])
                c = reservation_config([wanted, long, short], snap, policy())
                self.assertEqual(c['_capacity_claims']['n1']['task'], 'large')
                self.assertIn('reserved for large', choose(long['spec'], snap, c)[1])
                self.assertIsNotNone(choose(short['spec'], snap, c)[0])

    def test_configured_sixty_core_neb_reserves_natural_release(self):
        snap = snapshot()
        snap['nodes'] = [node(cpus=128, CPUAlloc='104', AllocMem='300000')]
        snap['limit_jobs'] = [dict(JobId='1', JobState='RUNNING', NodeList='n1',
                                   EndTime=slurm_time(snap['time'] + 1800),
                                   AllocTRES='cpu=40,mem=100000M')]
        neb = task('neb', [profile(60)], priority=31000)
        small = task('small', [profile(16)])
        short = task('short', [profile(16, wall=5)])
        ready = [neb, small, short]
        self.assertFalse(reservation_config(ready, snap, policy())['_capacity_claims'])
        config_with_neb = policy()
        config_with_neb['capacity_policy']['cpu_reservations_per_size'] = {'60': 'all'}
        c = reservation_config(ready, snap, config_with_neb)
        self.assertEqual(c['_capacity_claims']['n1']['cpus'], 60)
        self.assertIn('reserved for neb', choose(small['spec'], snap, c)[1])
        self.assertIsNotNone(choose(short['spec'], snap, c)[0])
        snap['nodes'][0]['CPUAlloc'] = '64'
        snap['limit_jobs'] = []
        self.assertEqual(queue_plan(ready, snap, reservation_config(ready, snap, config_with_neb))[0][0][0], 'neb')

    def test_cpu_reservation_keeps_gpu_host_headroom_after_backfill(self):
        snap = snapshot()
        snap['nodes'] = [node('n1', 'cpu,gpu', CPUAlloc='64', AllocMem='300000',
                              Gres='gpu:gpu-fast:4', AllocTRES='gres/gpu=1')]
        snap['limit_jobs'] = [dict(JobId='1', JobState='RUNNING', NodeList='n1',
                                   EndTime=slurm_time(snap['time'] + 1200),
                                   AllocTRES='cpu=32,mem=100000M')]
        placement = {'avoid_gpu_nodes': False}
        wanted = task('large', [profile(64, mem=524288)], placement=placement)
        c = reservation_config([wanted], snap, policy())
        claim = c['_capacity_claims']['n1']
        self.assertEqual(claim['gpu_headroom'], (12, 196608))

        for cpus, mem in ((32, 50000), (16, 200000)):
            with self.subTest(cpus=cpus, mem=mem):
                long = task('long', [profile(cpus, mem=mem)], placement=placement)
                short = task('short', [profile(cpus, wall=5, mem=mem)], placement=placement)
                self.assertIn('reserved for large', choose(long['spec'], snap, c)[1])
                self.assertIsNotNone(choose(short['spec'], snap, c)[0])

    def test_claim_owner_waits_for_large_profile_even_on_other_nodes(self):
        snap = snapshot()
        snap['nodes'] = [node('n1', cpus=128, CPUAlloc='88'), node('n2', cpus=32)]
        snap['limit_jobs'] = [dict(JobId='1', JobState='RUNNING', NodeList='n1',
                                   EndTime=slurm_time(snap['time'] + 1200),
                                   AllocTRES='cpu=32,mem=100000M')]
        wanted = task('large', [profile(32), profile(64)], priority=100)
        small = task('small', [profile(32)], priority=150)
        c = reservation_config([wanted, small], snap, policy())
        self.assertIn('waiting for reserved 64 CPU shape', choose(wanted['spec'], snap, c)[1])
        self.assertEqual(choose(small['spec'], snap, c)[0]['nodes'], ['n2'])
        self.assertEqual([tid for tid, _ in queue_plan([wanted, small], snap, c)[0]], ['small'])
        # When the observed job exits, 64 cores get the next slot even if
        # a higher-priority ordinary 32-core task still fits elsewhere.
        snap['nodes'][0]['CPUAlloc'] = '56'
        snap['limit_jobs'] = []
        c = policy()
        c['pool_limits']['jobs'] = 1
        c = reservation_config([wanted, small], snap, c)
        plan, _ = queue_plan([wanted, small], snap, c)
        self.assertEqual([(tid, sel['profile']['ranks_per_node']) for tid, sel in plan],
                         [('large', 64)])

    def test_shorter_fallback_returns_when_reservation_disappears(self):
        snap = snapshot()
        snap['nodes'] = [node('n1', cpus=128, CPUAlloc='88')]
        wanted = task('large', [profile(32), profile(64)])
        c = reservation_config([wanted], snap, policy())
        self.assertEqual(choose(wanted['spec'], snap, c)[0]['profile']['ranks_per_node'], 32)

    def test_releases_both_64_and_128_without_fragmenting_either(self):
        snap = snapshot()
        snap['nodes'] = [node('n1', cpus=128, CPUAlloc='64'),
                         node('n2', cpus=64, CPUAlloc='32'), node('n3', cpus=32)]
        snap['limit_jobs'] = [
            dict(JobId='1', JobState='RUNNING', NodeList='n1',
                 EndTime=slurm_time(snap['time'] + 1000), AllocTRES='cpu=64,mem=4G'),
            dict(JobId='2', JobState='RUNNING', NodeList='n2',
                 EndTime=slurm_time(snap['time'] + 900), AllocTRES='cpu=32,mem=4G'),
        ]
        wanted128 = task('wanted128', [profile(32), profile(64), profile(128)])
        wanted64 = task('wanted64', [profile(32), profile(64)])
        large = [wanted128, wanted64]
        c = reservation_config(large, snap, policy())
        self.assertEqual({name: row['cpus'] for name, row in c['_capacity_claims'].items()},
                         {'n1': 128, 'n2': 64})
        long = task('unreserved', [profile(32)], priority=500)
        self.assertEqual(choose(long['spec'], snap, c)[0]['nodes'], ['n3'])
        snap['nodes'][1].update(State='DRAIN')
        c = reservation_config(large, snap, policy())
        self.assertEqual(set(c['_capacity_claims']), {'n1'})
        self.assertEqual(choose(wanted64['spec'], snap, c)[0]['nodes'], ['n3'])
        snap['nodes'][0]['CPUAlloc'] = '0'
        snap['nodes'][1].update(State='IDLE', CPUAlloc='0')
        c = reservation_config(large, snap, policy())
        plan, _ = queue_plan(large, snap, c)
        self.assertEqual({tid: sel['profile']['ranks_per_node'] for tid, sel in plan},
                         {'wanted128': 128, 'wanted64': 64})

    def test_static_qos_limit_prevents_unusable_claim(self):
        snap = snapshot()
        snap['limits'] = dict(associations=[dict(account='lab', user='alice', qos='normal')],
                              qos=[dict(name='normal', user_tres='cpu=32')])
        wanted = task('large', [profile(32), profile(64)])
        c = reservation_config([wanted], snap, policy())
        self.assertFalse(c['_capacity_claims'])
        self.assertEqual(choose(wanted['spec'], snap, c)[0]['profile']['ranks_per_node'], 32)

    def test_urgent_and_gpu_work_can_run_with_cpu_reservation(self):
        snap = snapshot()
        snap['nodes'] = [node('n1', 'cpu,gpu', Gres='gpu:gpu-fast:1', CPUAlloc='64')]
        snap['limit_jobs'] = [dict(JobId='1', JobState='RUNNING', NodeList='n1',
                                   EndTime=slurm_time(snap['time'] + 1200),
                                   AllocTRES='cpu=64,mem=100000M')]
        wanted = task('large', [profile(32), profile(64)], priority=100,
                      placement={'avoid_gpu_nodes': False})
        c = reservation_config([wanted], snap, policy())
        self.assertEqual(c['_capacity_claims']['n1']['cpus'], 64)
        gpu = task('gpu', [profile(4, gpu='gpu-fast', mem=65536)])
        self.assertIsNotNone(choose(gpu['spec'], snap, c)[0])
        urgent_job = task('urgent', [profile(32)], priority=200, urgent=True,
                          placement={'avoid_gpu_nodes': False})
        plan, _ = queue_plan([wanted, urgent_job, gpu], snap, c)
        self.assertEqual(plan[0][0], 'urgent')

    def test_real_gpu_shape_reserves_more_than_base_memory(self):
        snap = snapshot()
        snap['nodes'] = [node('n1', 'cpu,gpu', mem=400000, Gres='gpu:gpu-fast:1',
                              AllocMem='200000')]
        wanted = task('optics', [profile(4, gpu='gpu-fast', mem=160000)], priority=120)
        other = task('cpu', [profile(32)], placement={'avoid_gpu_nodes': False})
        c = reservation_config([wanted, other], snap, policy())
        self.assertIn('reserved for optics', choose(other['spec'], snap, c)[1])
        self.assertIsNotNone(choose(wanted['spec'], snap, c)[0])

    def test_age_protection_and_pause_tag(self):
        snap = snapshot()
        t = task('active', [profile(32)])
        t['job_id'] = '1'
        job = dict(JobId='1', JobState='RUNNING', StartTime=slurm_time(snap['time'] - 7300))
        snap['jobs'].append(job)
        self.assertFalse(automatic_displacement_allowed(t, snap, policy()))
        t['spec']['tags'] = ['pause']
        self.assertTrue(automatic_displacement_allowed(t, snap, policy()))
        t['spec']['tags'] = []
        job['StartTime'] = slurm_time(snap['time'] - 3600)
        self.assertTrue(automatic_displacement_allowed(t, snap, policy()))
        del job['StartTime']
        self.assertFalse(automatic_displacement_allowed(t, snap, policy()))


    def test_walltime_rules_affect_only_matching_nonexperimental_shapes(self):
        cfg = policy()
        cfg['capacity_policy']['walltime_rules'] = [
            dict(labels={'project': 'example-project'},
                 profile={'ranks_per_node': 32, 'gpus_per_node': 0}, wall_minutes=80),
        ]
        candidate = task('walltime', [profile(32), profile(64)],
                         labels={'project': 'example-project'})['spec']
        self.assertEqual([p['wall_minutes'] for p in prepare_spec(candidate, cfg)['profiles']], [80, 60])
        self.assertEqual(candidate['profiles'][0]['wall_minutes'], 60)
        experimental = dict(candidate, experimental=True)
        self.assertEqual(prepare_spec(experimental, cfg), experimental)
