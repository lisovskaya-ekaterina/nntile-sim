"""Standalone experimental variants, never writes production source.
Run with PYTHONPATH=<repo>/src python audit_exact_extensions.py.
"""
from audit_exact_small import *
from itertools import product

def partition_case(weights,B):
    n=len(weights); m=sum(weights)//B; assert m*B==sum(weights)
    items=[f'A{j}' for j in range(n)]; fill=[f'X{j}' for j in range(n)]
    sizes=dict(zip(items,weights)); sizes.update(dict.fromkeys(fill+['Z'],1))
    rows=[[(a,'W') for a in items]]; ps=[1]
    for _ in range(m):rows += [[('Z','W')],[(a,'R') for a in items]]; ps += [B,1]
    rows += [[(a,'W') for a in fill+['Z']],[(a,'R') for a in items]]; ps += [1,1]
    return (*case(rows,sizes,ps,n+1,max(weights),1,1),sum(ps)+sum(weights))

def variants():
    # Source is copied into an independent Python namespace; no source file is modified.
    src=inspect.getsource(exact_module.exact_us)
    ns=dict(vars(exact_module))
    eager=src.replace('        pinned =','        can_start = False\n        pinned =').replace('                after =','                can_start = True\n                after =').replace('                    offer((i, gpu, dirty, ct, h, ht, bit, saves[k]), time)','                    can_start = True\n                    offer((i, gpu, dirty, ct, h, ht, bit, saves[k]), time)').replace('                offer((i, gpu | bit, dirty, ct, bit, loads[k], d, dt), time)','                can_start = True\n                offer((i, gpu | bit, dirty, ct, bit, loads[k], d, dt), time)').replace('        if active:','        if active and not can_start:')
    exec(eager,ns); eager=ns['exact_us']
    # A* proof-of-concept: remaining work plus prefix H2D and dirty-version blockers.
    code='''    suffix = [0]*(len(tasks)+1)
    for k in reversed(range(len(tasks))): suffix[k]=suffix[k+1]+duration[k]
    def estimate(state):
        i,gpu,dirty,ct,h,ht,d,dt=state
        ans=max(ct+suffix[i], ht, dt)
        missing=0; blocked=0; need_h=0; need_d=0
        for k in range(i,len(tasks)):
            missing |= read[k] & live[i] & ~gpu & ~blocked
            need_h |= read[k] & live[i] & h & ~blocked
            # Find dirty live versions which must leave GPU at this task before a later read.
            for j,bit in enumerate(bits):
                if ((dirty | (write[i-1] if ct else 0)) & live[i] & bit and not blocked & bit and not need[k] & bit and sizes[need[k] | bit] > capacity
                    and live[k] & bit):
                    need_d |= bit
            hh=(ht+sum(loads[j] for j,bit in enumerate(bits) if missing & bit)) if missing else (ht if need_h else 0)
            dd=(dt+sum(saves[j] for j,bit in enumerate(bits) if need_d & bit and not d & bit)) if need_d else 0
            # Active conflicting operations must end before a task using that chunk.
            ans=max(ans, max(ct+suffix[i]-suffix[k],hh,dd,ht if need[k]&h else 0,dt if need[k]&d else 0)+suffix[k])
            blocked |= write[k]
        return ans
'''
    astar=src.replace('    queue = [(0, 0, start)]',code+'    queue = [(estimate(start), 0, 0, start)]').replace('heappush(queue, (time, next(serial), state))','heappush(queue, (time+estimate(state), time, next(serial), state))').replace('        time, _, state = heappop(queue)','        _, time, _, state = heappop(queue)')
    ns2=dict(vars(exact_module));exec(astar,ns2); return eager,ns2['exact_us'],ns2

def main():
    eager,astar,ns=variants()
    for weights,B in [([2,2],2),([1,3],2),([1,2,3],3),([2,2,2],3)]:
        ts,cfg,target=partition_case(weights,B)
        print('PARTITION',weights,B,'target',target,'exact',exact_us(ts,cfg),'grid',reference(ts,cfg)[0],'A*',astar(ts,cfg),flush=True)
    ts,cfg=case([[ ('A','W') ],[('B','W')],[('A','R')]],{'A':2,'B':1},[1,1,1],2,2,1,1)
    print('EAGER_MINIMAL',exact_us(ts,cfg),eager(ts,cfg),reference(ts,cfg)[0],flush=True)
    rng=Random(741); first=None; tested=0; base_push=astar_push=base_pop=astar_pop=0; improved=equal=worse=0
    for k in range(500):
        names='ABC' if k<200 else 'ABCD'; slots=rng.randint(1,min(3,len(names)));sizes={a:rng.randint(1,3) for a in names}
        rows=[[(a,rng.choice(['R','W','RW'])) for a in rng.sample(list(names),rng.randint(1,min(2,slots)))] for _ in range(rng.randint(3,6))]
        ps=[rng.randint(1,3) for _ in rows]; ts,cfg=case(rows,sizes,ps,slots,3,rng.choice([1,2]),rng.choice([1,2])); a,bs=counted_exact(ts,cfg); stats=Counter(); op=ns['heappush']; oq=ns['heappop']
        def pp(q,item):stats['push']+=1;op(q,item)
        def pq(q):stats['pop']+=1;return oq(q)
        ns['heappush']=pp;ns['heappop']=pq
        try:b=astar(ts,cfg)
        finally:ns['heappush']=op;ns['heappop']=oq
        assert a==b,(k,a,b,rows)
        base_push+=bs['pushes'];astar_push+=stats['push']
        if stats['push']<bs['pushes']:improved+=1
        elif stats['push']==bs['pushes']:equal+=1
        else:worse+=1
        if first is None:
            c=eager(ts,cfg)
            if c!=a:
                first=k; print('EAGER_COUNTEREXAMPLE',k,rows,sizes,ps,slots,cfg.h2d_bytes_per_us,cfg.d2h_bytes_per_us,a,c,'grid',reference(ts,cfg)[0],flush=True)
        tested+=1
    print('ASTAR_RANDOM',tested,'mismatches',0,'base_pushes',base_push,'astar_pushes',astar_push,'improved/equal/worse',improved,equal,worse,flush=True)
    for n in range(2,11):
        names=[str(j) for j in range(n)];ts,cfg=case([[(a,'R') for a in names]],dict.fromkeys(names,1),[1],n,1,1,1)
        stats=Counter();orig=ns['heappush']
        def push(q,item):stats['pushes']+=1;stats['max_queue']=max(stats['max_queue'],len(q)+1);orig(q,item)
        ns['heappush']=push
        try:a=astar(ts,cfg)
        finally:ns['heappush']=orig
        print('ASTAR_GROWTH',n,a,dict(stats),flush=True)
if __name__=='__main__':main()
