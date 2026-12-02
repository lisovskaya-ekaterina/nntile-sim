"""Standalone audit for 3e53b9a; run with PYTHONPATH=<repo>/src python audit_exact_small.py."""
from fractions import Fraction as F
from heapq import heappush, heappop
from itertools import count
from random import Random
from math import lcm
from collections import Counter
import inspect
from dataclasses import replace
from nntile_sim.model import Task, Access
from nntile_sim.core.engine import Config, Event, SimulationResult
from nntile_sim.core.exact_small import exact_us
from nntile_sim.core.validation import validate
from nntile_sim.core.scheduling.bounds import lower_bound_us
import nntile_sim.core.exact_small as exact_module

def make(rows, sizes, durations):
    return [Task(str(i),'op',(),tuple(Access(a,sizes[a],m) for a,m in row),0,p/1e6,i,()) for i,(row,p) in enumerate(zip(rows,durations))]

def reference(tasks,cfg,limit=300000):
    # Deliberately separate CPU and GPU version numbers, including stale CPU copies.
    # Independent chunk expansion (no call to the production splitter).
    sizes={a.handle:a.size_bytes for t in tasks for a in t.accesses}; names=[]; payload=[]; reserve=[]; ix={}
    overrides=dict(cfg.chunk_sizes_by_handle or ())
    for a,b in sorted(sizes.items()):
        w=overrides.get(a,cfg.chunk_size_bytes or b); ix[a]=set()
        for k,off in enumerate(range(0,b,w)):
            ix[a].add(len(names)); names.append((a,k)); payload.append(min(w,b-off)); reserve.append(w)
    n=len(names); K=cfg.capacity_bytes
    R=[];W=[];N=[]
    for t in tasks:
        R.append(set().union(*(ix[a.handle] for a in t.accesses if a.reads_previous_value))); W.append(set().union(*(ix[a.handle] for a in t.accesses if a.writes_value))); N.append(R[-1]|W[-1])
    # Version at the beginning of each task; write creates version i+1.
    v=[0]*n; V=[tuple(v)]
    for i,ws in enumerate(W):
        for j in ws:v[j]=i+1
        V.append(tuple(v))
    initial=tuple(0 if next((j in R[i] for i in range(len(N)) if j in N[i]),False) else -1 for j in range(n))
    pd=[F(str(t.duration_us)) for t in tasks]; hd=[F(b)/F(str(cfg.h2d_bytes_per_us)) for b in payload]; dd=[F(b)/F(str(cfg.d2h_bytes_per_us)) for b in payload]
    scale=lcm(*(x.denominator for x in pd+hd+dd)); assert scale<=24,scale
    pd,hd,dd=([int(x*scale) for x in z] for z in (pd,hd,dd))
    # i completed tasks; gpu -2 absent, -1 reserved but invalid; cpu version, active timers.
    start=(0,(-2,)*n,initial,0,-1,0,-1,0)
    Q=[(0,0,start)]; dist={start:0}; seq=count(1); popped=0
    def offer(s,t):
        if t<dist.get(s,float('inf')):dist[s]=t;heappush(Q,(t,next(seq),s))
    def upd(a,j,x):return a[:j]+(x,)+a[j+1:]
    while Q:
        t,_,s=heappop(Q)
        if t!=dist[s]:continue
        popped+=1
        i,g,c,ct,h,ht,d,dt=s
        if i==len(tasks) and not(ht or dt):return F(t,scale),len(dist),popped
        if len(dist)>limit:raise RuntimeError('reference budget')
        pin=N[i] if ct else set(); lock=pin|{h,d}; used=sum(reserve[j] for j,x in enumerate(g) if x!=-2)
        if i<len(tasks) and not ct and not N[i]&{h,d} and all(g[j]==V[i][j] for j in R[i]) and used+sum(reserve[j] for j in N[i] if g[j]==-2)<=K:
            gg=tuple(-1 if j in W[i] and g[j]==-2 else g[j] for j in range(n))
            if pd[i]:offer((i,gg,c,pd[i],h,ht,d,dt),t)
            else:
                for j in W[i]:gg=upd(gg,j,i+1)
                offer((i+1,gg,c,0,h,ht,d,dt),t)
        for j in range(n):
            if j in lock:continue
            if g[j]!=-2:
                future=next((j in R[k] for k in range(i+bool(ct),len(N)) if j in N[k]),False)
                if not future or c[j]==V[i][j]:offer((i,upd(g,j,-2),c,ct,h,ht,d,dt),t)
                # Unlike original, allow even unnecessary writebacks.
                if d==-1 and g[j]==V[i][j]:offer((i,g,c,ct,h,ht,j,dd[j]),t)
            elif h==-1 and used+reserve[j]<=K and c[j]==V[i][j]:
                # Unlike original, allow prefetch even if version is dead.
                offer((i,upd(g,j,-1),c,ct,j,hd[j],d,dt),t)
        # Allow every grid tick, even between operation completions.
        if ct or ht or dt:
            gg,cc,ii=g,c,i
            if ct==1:
                for j in W[i]:gg=upd(gg,j,i+1)
                ii+=1
            if ht==1:gg=upd(gg,h,c[h])
            if dt==1:cc=upd(cc,d,g[d])
            offer((ii,gg,cc,max(0,ct-1),h if ht>1 else -1,max(0,ht-1),d if dt>1 else -1,max(0,dt-1)),t+1)
    raise RuntimeError('reference infeasible')

def counted_exact(tasks,cfg,limit=200000):
    orig=exact_module.heappush; counts=Counter()
    def push(q,item):
        counts['pushes']+=1; counts['max_queue']=max(counts['max_queue'],len(q)+1); orig(q,item)
    exact_module.heappush=push
    try:return exact_us(tasks,cfg,max_states=limit),dict(counts)
    finally:exact_module.heappush=orig

def case(rows, sizes, ps, slots=2,width=2,h=1,d=1):
    ts=make(rows,sizes,ps); cfg=Config(slots*width,h,d,compute_order='custom',custom_order=tuple(t.job_id for t in ts),chunk_size_bytes=width)
    return ts,cfg

def main():
    examples=[
      ('overwrite_dead',[[('A','W')],[('B','W')],[('A','W')]],{'A':1,'B':2},[1,2,1],1,2,1,1),
      ('dirty_live',[[('A','W')],[('B','W')],[('A','R')]],{'A':1,'B':2},[1,2,1],1,2,1,1),
      ('triple_completion',[[('A','W')],[('B','W')],[('A','R'),('C','R')]],dict.fromkeys('ABC',2),[1,2,1],3,2,1,1),
      ('zero_write_read',[[('A','W')],[('A','R')]],{'A':1},[0,0],1,2,1,1),
      ('tail_fraction',[[('A','R')],[('B','RW')],[('C','R')],[('B','R')]],{'A':1,'B':2,'C':1},[1,2,1,2],2,2,2,2),
      ('wait',[[('A','W')],[('B','R')],[('A','RW')],[('C','R')],[('A','R')]],{'A':2,'B':1,'C':2},[1,3,1,1,1],2,2,1,1),
    ]
    for label,*args in examples:
        ts,cfg=case(*args); a=exact_us(ts,cfg); b,states,_=reference(ts,cfg); print('CASE',label,a,b,states,flush=True); assert a==b
    rng=Random(123); done=0; mismatches=0; budgets=0; bad_lb=0; maxref=0
    for k in range(160):
        names='ABC' if k<120 else 'ABCD'; slots=rng.randint(1,min(3,len(names))); sizes={a:rng.randint(1,2) for a in names}; rows=[]
        for _ in range(rng.randint(2,5)):
            rows.append([(a,rng.choice(['R','W','RW','RWC'])) for a in rng.sample(list(names),rng.randint(1,min(slots,2)))])
        ts,cfg=case(rows,sizes,[rng.choice([0,1,2,3]) for _ in rows],slots,2,rng.choice([1,2]),rng.choice([1,2]))
        try:a=exact_us(ts,cfg); b,states,_=reference(ts,cfg)
        except RuntimeError as e: budgets+=1;print('BUDGET',k,e,flush=True);continue
        done+=1;maxref=max(maxref,states)
        if a!=b:mismatches+=1;print('MISMATCH',k,rows,sizes,a,b,flush=True)
        if lower_bound_us(ts,cfg)>float(a)+1e-6:bad_lb+=1;print('BOUND',k,flush=True)
    print('RANDOM',done,mismatches,budgets,'bad_lb',bad_lb,'maxref',maxref,flush=True)
    rng=Random(456); done=0; mismatches=0; budgets=0
    for k in range(60):
        sizes={a:rng.randint(1,3) for a in 'ABC'}; width=2; slots=rng.randint(2,3)
        rows=[[(a,rng.choice(['R','W','RW','RWC']))] for a in (rng.choice('ABC') for _ in range(rng.randint(3,5)))]; ts,cfg=case(rows,sizes,[rng.choice([0,1,2,3]) for _ in rows],slots,width,rng.choice([1,2]),rng.choice([1,2]))
        if k>=30:
            cfg=replace(cfg,chunk_sizes_by_handle=(('A',1),('B',3),('C',2)),capacity_bytes=6)
        try:a=exact_us(ts,cfg); b,states,_=reference(ts,cfg)
        except RuntimeError as e:budgets+=1;print('MULTI_BUDGET',k,e,flush=True);continue
        done+=1
        if a!=b:mismatches+=1;print('MULTI_MISMATCH',k,rows,sizes,a,b,flush=True)
    print('MULTI',done,mismatches,budgets,flush=True)
    # Explicit, optimal simultaneous completion of all three lanes.
    ts,cfg=case([[('A','W')],[('B','W')],[('B','R'),('C','R'),('D','W')],[('A','R')]],dict.fromkeys('ABCD',2),[1,2,1,1],3,2,1,1)
    def e(l,a,h,j,s,f):return Event(l,a,h,j,s,f,0)
    ev=[e('Memory','ALLOC','A:0',None,0,0),e('Compute','COMPUTE',None,'0',0,1),e('Memory','ALLOC','B:0',None,1,1),e('Compute','COMPUTE',None,'1',1,3),e('H2D','LOAD','C:0',None,1,3),e('D2H','UNLOAD','A:0',None,1,3),e('Memory','DROP','A:0',None,3,3),e('Memory','ALLOC','D:0',None,3,3),e('Compute','COMPUTE',None,'2',3,4),e('Memory','DROP','D:0',None,4,4),e('H2D','LOAD','A:0',None,4,6),e('Compute','COMPUTE',None,'3',6,7)]
    res=SimulationResult(ev,7,6,4,2,4)
    print('TRIPLE_EXPLICIT',exact_us(ts,cfg),reference(ts,cfg)[0],validate(ts,cfg,res),flush=True)

    for n in range(2,11):
        names=[str(j) for j in range(n)]; ts,cfg=case([[(a,'R') for a in names]],dict.fromkeys(names,1),[1],n,1,1,1)
        a,stats=counted_exact(ts,cfg);print('GROWTH',n,a,stats,flush=True)
    # Zero-duration W: solver can allocate and write atomically, validator end sorts before ALLOC/start.
    ts,cfg=case([[('A','W')]],{'A':1},[0],1,1,1,1)
    events=[Event('Memory','ALLOC','A:0',None,0,0,1),Event('Compute','COMPUTE',None,'0',0,0,1)]
    res=SimulationResult(events,0,1,0,0,1)
    print('ZERO_VALIDATOR',exact_us(ts,cfg),validate(ts,cfg,res),flush=True)
    ts,cfg=case([[('A','R')],[('A','R')]],{'A':1},[1,1],1,2,1,1)
    ts[1]=replace(ts[1],accesses=(Access('A',2,'R'),));print('INCONSISTENT_SIZE',exact_us(ts,cfg),flush=True)
    ts,cfg=case([[('A','R')]],{'A':1},[-1],1,1,1,1)
    print('NEGATIVE_DURATION',exact_us(ts,cfg),flush=True)
if __name__=='__main__':main()
