"""Preserve runnable large shapes and the host resources needed by free GPUs."""

from datetime import datetime
import re
import time

from .common import mib, seconds, tres


def timestamp(value):
    try:
        return datetime.fromisoformat(value).timestamp()
    except (TypeError, ValueError):
        return None


def automatic_displacement_allowed(task, snapshot, config):
    limit = config.get('capacity_policy', {}).get('protect_running_seconds')
    if limit is None or 'pause' in task['spec'].get('tags', ()):
        return True
    jid = task.get('job_id')
    job = next((j for j in snapshot.get('jobs', ()) if jid and j.get('JobId') == jid), None)
    if not job or job.get('JobState') != 'RUNNING':
        return False
    start = timestamp(job.get('StartTime'))
    if start is not None:
        elapsed = time.time() - start
    else:
        try:
            elapsed = seconds(job['RunTime'])
        except (KeyError, ValueError, OverflowError):
            return False
        elapsed += max(0, time.time() - snapshot.get('time', time.time()))
    return 0 <= elapsed <= limit


def checkpoint_attempt_allowed(task):
    return len(task['attempts']) < task['spec']['max_attempts']


def free_host(node):
    return (
        int(node.get('CPUEfctv', node.get('CPUTot', 0))) - int(node.get('CPUAlloc', 0)),
        int(node.get('RealMemory', 0)) - int(node.get('AllocMem', 0)),
    )


def gpu_headroom(node, config):
    """Minimum host resources for each still-unallocated physical card."""
    policy = config.get('capacity_policy', {}).get('gpu_headroom')
    if not policy:
        return 0, 0
    devices = [(kind, int(count)) for kind, count in
               re.findall(r'gpu:([^:,()]+):(\d+)', node.get('Gres', ''))]
    count = sum(slots for _, slots in devices)
    if not count:
        count = int(tres(node.get('CfgTRES', '')).get('gres/gpu', 0))
        devices = [('default', count)] if count else []
    if not count:
        return 0, 0
    unused = max(0, count - int(tres(node.get('AllocTRES', '')).get('gres/gpu', 0)))
    # If only aggregate usage is visible, retain the most demanding free mix.
    reserve = []
    for axis, total in enumerate((
        int(node.get('CPUEfctv', node.get('CPUTot', 0))), int(node.get('RealMemory', 0))
    )):
        per_card = [policy.get(kind, policy.get('default', (0, 0)))[axis]
                    for kind, slots in devices for _ in range(slots)]
        reserve.append(sum(min(value, total // count)
                           for value in sorted(per_card, reverse=True)[:unused]))
    return tuple(reserve)


def admission_blocker(node, profile, snapshot, config, placement, cpus, mem):
    free_cpu, free_mem = free_host(node)
    if not profile.get('gpus_per_node'):
        cpu_reserve, mem_reserve = gpu_headroom(node, config)
        if ((cpu_reserve and free_cpu - cpus < cpu_reserve)
                or (mem_reserve and free_mem - mem < mem_reserve)):
            return 'CPU/RAM reserved for free GPUs'

    claim = config.get('_capacity_claims', {}).get(node['NodeName'])
    if not claim or placement.get('_workdir') == claim['workdir']:
        return None
    if placement.get('_urgent') and placement.get('_priority', 0) > claim['priority']:
        return None
    if claim['gpu']:
        # Protect the ready GPU shape from a CPU launch, not from other GPU jobs.
        if profile.get('gpus_per_node'):
            return None
    elif profile.get('gpus_per_node'):
        return None
    if any(j['JobId'] == 'plan-' + claim['task'] for j in snapshot.get('jobs', ())):
        return None
    finish = snapshot['time'] + profile['wall_minutes'] * 60 + config.get('backfill_margin_seconds', 120)
    if finish <= claim['ready_at']:
        return None
    cpu_headroom, mem_headroom = claim.get('gpu_headroom', (0, 0))
    if (free_cpu + claim['released_cpu'] - cpus < claim['cpus'] + cpu_headroom
            or free_mem + claim['released_mem'] - mem < claim['mem_mib'] + mem_headroom):
        return 'capacity reserved for ' + claim['task']
    return None


def reserved_cpu_shape(spec, config):
    """The owner of a CPU reservation must submit at least the reserved shape."""
    return next((claim for claim in config.get('_capacity_claims', {}).values()
                 if not claim['gpu'] and claim['workdir'] == spec['workdir']), None)


def node_releases(snapshot, horizon):
    """Predict only known natural ends of single-node Slurm allocations."""
    now = snapshot['time']
    nodes = {n['NodeName'] for n in snapshot['nodes']}
    releases = {}
    seen = set()
    for j in snapshot.get('limit_jobs', snapshot.get('jobs', ())):
        name = j.get('NodeList')
        jid = j['JobId']
        if jid in seen or name not in nodes or j.get('JobState') != 'RUNNING':
            continue
        end = timestamp(j.get('EndTime'))
        if end is None or not now < end <= now + horizon:
            continue
        allocated = tres(j.get('AllocTRES', ''))
        seen.add(jid)
        releases.setdefault(name, []).append((
            end, int(allocated.get('cpu', 0)), int(mib(allocated.get('mem', '0'))),
            int(allocated.get('gres/gpu', 0))
        ))
    return releases


def apply_walltime_rules(spec, config):
    """Apply a uniquely matching administrator walltime rule to each profile."""
    rules = config.get('capacity_policy', {}).get('walltime_rules', ())
    if not rules or spec.get('kind') != 'batch' or spec.get('experimental'):
        return spec
    labels = spec.get('labels', {})
    matches = [rule for rule in rules if rule['labels'] and
               all(labels.get(key) == value for key, value in rule['labels'].items())]
    if not matches:
        return spec
    profiles = []
    for profile in spec['profiles']:
        applicable = [rule for rule in matches if all(
            profile.get(key, 0 if key == 'gpus_per_node' else None) == value
            for key, value in rule['profile'].items()
        )]
        if len(applicable) == 1:
            minutes = applicable[0]['wall_minutes']
            if type(minutes) is not int or minutes < 1:
                raise ValueError('Capacity walltime must be a positive number of minutes')
            profile = dict(profile, wall_minutes=minutes)
        profiles.append(profile)
    return dict(spec, profiles=profiles)


def reservation_config(ready, snapshot, config):
    """Reserve configured CPU shapes and GPU opportunities at natural job ends."""
    from .plugins import prepare_spec as apply
    from .fair_share import contract
    from .limits import live_blockers
    from .scheduler import eligible_nodes, fits_limits, full_node_cpu_profile, memory, node_admission_config, selection_score, shape, urgent

    policy = config.get('capacity_policy', {})
    horizon = policy.get('lookahead_seconds', 0)
    if not horizon or not snapshot.get('time'):
        return config

    releases = node_releases(snapshot, horizon)
    now = snapshot['time']
    claims = {}
    configured = {int(size): limit for size, limit in policy.get('cpu_reservations_per_size', {}).items()}
    targets = {'gpu': 1}
    for size, limit in configured.items():
        targets[size]=len(snapshot['nodes']) if limit=='all' else limit
    counts = dict.fromkeys(targets, 0)
    ordered = sorted(ready, key=lambda task: (
        not urgent(task['spec']), -task['spec']['priority'], task['created'], task['id']
    ))
    empty_cluster = dict(snapshot, jobs=[], account_jobs=[])
    if 'limit_jobs' in snapshot:
        empty_cluster['limit_jobs'] = []
    pool = dict(config['pool_limits'])
    pool['jobs'] -= config.get('interactive_reserve_jobs', 1)
    examined = set()
    for task in ordered:
        spec = apply(task['spec'], config)
        if spec['kind'] != 'batch':
            continue
        placement = spec.get('placement', {})
        fair = contract(spec, config)
        profiles = sorted(spec['profiles'], key=lambda p: selection_score(
            spec, {'profile': p, 'nodes': [], 'placement_cost': 0}, config
        ))
        for p in profiles:
            whole_node = urgent(spec) and placement.get('preempt_for_cpu_capacity')
            if whole_node and not full_node_cpu_profile(p, config):
                continue
            cpus = p['ranks_per_node'] * p['threads']
            gpu = bool(p.get('gpus_per_node'))
            category = 'gpu' if gpu else cpus
            if (category not in targets or counts[category]>=targets[category]
                    or p['nodes'] != 1 or p['slowdown'] > spec['max_slowdown']):
                continue
            if (placement.get('allow_fallback') is False and placement.get('preferred_partitions')
                    and p['partition'] not in placement['preferred_partitions']):
                continue
            candidate_config = node_admission_config(spec, config)
            profile_key = (category, p['partition'], cpus, memory(p), p['wall_minutes'],
                           p.get('gpu_type'), p.get('gpus_per_node'), bool(p.get('cpu_only')),
                           tuple(p.get('allowed_nodes', ())), tuple(candidate_config.get('excluded_nodes', ())),
                           repr(placement), tuple(sorted(spec.get('users', config['users']))))
            authorized = spec.get('users', config['users'])
            request = shape(p)
            empty_usage = dict.fromkeys(request, 0)
            if (not fits_limits(empty_usage, request, pool)
                    or (fair and request['cpus'] > fair['demand_cpus'])):
                continue
            permitted = any(
                account.get('enabled') and (user == config['owner'] or account.get('authorized'))
                and p['partition'] in account.get('partitions', ())
                and fits_limits(empty_usage, request, account.get('limits', {}))
                and _partition_permits(snapshot['partitions'].get(p['partition'], {}), account)
                and not live_blockers(user, account, p, empty_cluster)
                for user in authorized if (account := config['users'].get(user))
            )
            if not permitted or profile_key in examined:
                continue
            nodes = []
            for node in snapshot['nodes']:
                name = node['NodeName']
                if name in claims or p['partition'] not in node.get('Partitions', '').split(','):
                    continue
                # A GPU consumer on an otherwise idle card might need more than the baseline.
                # Preserve a CPU-only large block on non-GPU hosts if at all possible.
                events = [(now, 0, 0, 0), *sorted(releases.get(name, ()))]
                cpu = mem = cards = 0
                for when, released_cpu, released_mem, released_gpu in events:
                    cpu = min(int(node['CPUAlloc']), cpu + released_cpu)
                    mem = min(int(node['AllocMem']), mem + released_mem)
                    cards += released_gpu
                    n = dict(node, CPUAlloc=str(max(0, int(node['CPUAlloc']) - cpu)),
                             AllocMem=str(max(0, int(node['AllocMem']) - mem)))
                    alloc = tres(n.get('AllocTRES', ''))
                    alloc['gres/gpu'] = str(max(0, int(alloc.get('gres/gpu', 0)) - cards))
                    n['AllocTRES'] = ','.join(f'{key}={value}' for key, value in alloc.items())
                    projected = dict(snapshot, nodes=[n])
                    opts = eligible_nodes(p, projected, candidate_config, dict(placement, _full_node=whole_node))
                    if opts:
                        headroom = (0, 0) if gpu else gpu_headroom(n, candidate_config)
                        nodes.append((when, opts[0], cpu, mem, headroom))
                        break
            if not nodes:
                examined.add(profile_key)
                continue
            when, (_, _, name), cpu, mem, headroom = min(nodes)
            claims[name] = dict(task=task['id'], priority=spec['priority'], workdir=spec['workdir'],
                                ready_at=when, cpus=cpus, mem_mib=memory(p), gpu=gpu,
                                released_cpu=cpu, released_mem=mem, gpu_headroom=headroom)
            counts[category]+=1
            break
        if all(counts[category]>=target for category,target in targets.items()):
            break
    return dict(config, _capacity_claims=claims)


def _partition_permits(partition, account):
    allowed = partition.get('AllowAccounts', 'ALL').split(',')
    denied = partition.get('DenyAccounts', '').split(',')
    groups = partition.get('AllowGroups', 'ALL').split(',')
    return (('ALL' in allowed or account['account'] in allowed) and account['account'] not in denied
            and ('ALL' in groups or bool(set(account.get('unix_groups', ())) & set(groups))))
