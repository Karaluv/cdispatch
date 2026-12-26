"""Bounded execution of a validated packing plan, in its existing priority order."""
import copy
import time
from .common import ACTIVE
from .scheduler import choose, reserve
from .planning import ready_tasks, checkpoint_barrier
from .parent_transfer import parent_id
from .shared import pool_snapshot
from .capacity import reservation_config
from .failure_circuits import filter_ready

MAX_ADMISSIONS = 3
BUDGET_SECONDS = 60


def pending_overlay(daemon, snapshot):
    """Reserve accepted own submissions still pending/unobserved in fresh Slurm."""
    observed={j['JobId']:j for j in snapshot['jobs']}
    for task in daemon.state['tasks'].values():
        if task['state']!='PENDING' or not task.get('job_id') or task.get('selection',{}).get('shared'):continue
        jid=task['job_id'];job=observed.get(jid)
        if job and job.get('JobState')!='PENDING':continue
        # Replace the pending accounting row, never count one allocation twice.
        for key in ('jobs','account_jobs','limit_jobs'):
            if key in snapshot:snapshot[key]=[j for j in snapshot[key] if j['JobId']!=jid]
        reserve(snapshot,task['selection'],jid,task.get('job_name',jid))


def revalidate(daemon, tid, planned):
    daemon.snapshot=daemon.slurm.snapshot();daemon.snapshot['time']=time.time()
    daemon.reconcile()
    if daemon.state.get('circuit') or checkpoint_barrier(daemon.state['tasks']):return None,'circuit/checkpoint barrier after fresh reconciliation'
    pool_snapshot(daemon.root,daemon.config,daemon.snapshot,daemon.state['tasks'])
    pending_overlay(daemon,daemon.snapshot)
    task=daemon.state['tasks'][tid]
    if daemon.config.get('capacity_policy',{}).get('lookahead_seconds'):
        relevant=daemon.state['tasks']
    else:
        relevant={k:t for k,t in daemon.state['tasks'].items() if t['state'] in ACTIVE or k==tid or k==parent_id(task) or k in task['spec'].get('depends_on',[])}
    ready,blocked=ready_tasks(relevant,daemon.state.get('paused',False))
    ready,circuit_blocked=filter_ready(ready,daemon.state)
    blocked.update(circuit_blocked)
    candidate=next((t for t in ready if t['id']==tid),None)
    if candidate is None:return None,blocked.get(tid,{}).get('reason','task no longer ready')
    narrow=copy.deepcopy(candidate['spec'])
    # Preserve the exact planned qualified profile/account/nodes and user pins.
    profile=copy.deepcopy(planned['profile']);profile['allowed_nodes']=list(planned['nodes'])
    narrow['profiles']=[profile];narrow['users']=[planned['user']]
    if planned.get('application_profile_rule'):narrow['_application_profile_rule']=planned['application_profile_rule']
    config=reservation_config(ready,daemon.snapshot,daemon.config)
    return choose(narrow,daemon.snapshot,config)


def submit_plan(daemon, plan):
    """Do not let a short first GPU job repeatedly erase the ready CPU tail."""
    deadline=time.monotonic()+BUDGET_SECONDS
    for index,(tid,planned) in enumerate(plan[:MAX_ADMISSIONS]):
        if getattr(daemon,'stop',False) or daemon.state.get('circuit'):break
        if index or planned.get('backfill'):
            # Refresh even the first assignment if it depends on a timed window.
            if time.monotonic()>=deadline:break
            if any(not p.name.startswith('submit-') for p in (daemon.root/'inbox').glob('*.json')):break
            if index:
                delay=max(0,daemon.config['submit_interval']-(time.time()-daemon.state['last_submit']))
                if time.monotonic()+delay>=deadline:break
                if delay:time.sleep(delay)
            if getattr(daemon,'stop',False):break
            try:selection,reason=revalidate(daemon,tid,planned)
            except Exception as error:
                daemon.error=str(error);daemon.event(None,'CONTROL_ERROR',error=str(error),stage='planned admission refresh');break
            if selection is None:
                daemon.event(tid,'PLAN_FOLLOWUP_DEFERRED' if index else 'BACKFILL_DEFERRED',reason=reason);break
            if time.monotonic()>=deadline or getattr(daemon,'stop',False) or daemon.state.get('circuit'):break
        else:selection=planned
        task=daemon.state['tasks'][tid]
        if task['state']!='QUEUED' or task.get('cancel_requested'):break
        daemon.submit(task,selection)
        if task['state'] in ('SUBMITTING','SUBMIT_UNKNOWN') or daemon.state.get('circuit'):break
