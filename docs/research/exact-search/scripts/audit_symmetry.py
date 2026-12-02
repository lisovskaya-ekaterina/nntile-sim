"""Standalone stage 3 audit. PYTHONPATH=<repo>/src python audit_symmetry.py"""
from audit_exact_small import *
from audit_exact_extensions import variants,partition_case
import time,tracemalloc,json,statistics
from collections import defaultdict

def build(sym=False, astar=False, check=False, exhaustive=False):
    if astar:
        _,_,ns=variants()
        # Obtain the actual previous prototype's source by intercepting exec is unnecessary:
        # extract its literal estimate body from the previous audit script.
        import ast, audit_exact_extensions as ext
        tree=ast.parse(inspect.getsource(ext.variants)); code=next(x.value.value for x in ast.walk(tree) if isinstance(x,ast.Assign) and any(isinstance(y,ast.Name) and y.id=='code' for y in x.targets))
    src=inspect.getsource(exact_module.exact_us)
    if astar: src=src.replace('    queue = [(0, 0, start)]',code+'    queue = [(estimate(start), 0, 0, start)]').replace('heappush(queue, (time, next(serial), state))','heappush(queue, (time+estimate(state), time, next(serial), state))').replace('        time, _, state = heappop(queue)','        _, time, _, state = heappop(queue)')
    if sym:
        src=src.replace('    def offer(state, time):','''    groups = defaultdict(list)
    for j,b in enumerate(bits):
        groups[(chunks[j].reserved_bytes,chunks[j].size_bytes,tuple((bool(N&b),bool(R&b),bool(W&b)) for N,R,W in zip(need,read,write)))].append(b)
    groups = [g for g in groups.values() if len(g)>1]
    def canonical(state):
        i,gpu,dirty,ct,h,ht,d,dt=state
        for group in groups:
            flags=sorted((bool(gpu&b),bool(dirty&b),bool(h&b),bool(d&b)) for b in group)
            mask=sum(group)
            gpu &= ~mask; dirty &= ~mask; h &= ~mask; d &= ~mask
            for b,(G,D,H,E) in zip(group,flags):
                if G: gpu |= b
                if D: dirty |= b
                if H: h |= b
                if E: d |= b
        return (i,gpu,dirty,ct,h,ht,d,dt)
    def offer(state, time):
        state=canonical(state)''')
    src=src.replace('    while queue:', '    expanded=0; peak=1; pushes=0\n    while queue:').replace('        i, gpu, dirty, ct, h, ht, d, dt = state','        expanded+=1\n        i, gpu, dirty, ct, h, ht, d, dt = state').replace('            return Fraction(time)','            return Fraction(time),len(distance),expanded,peak,pushes').replace('    def offer(state, time):','    def offer(state, time):\n        nonlocal peak,pushes').replace('            heappush(queue,','            pushes+=1; peak=max(peak,len(queue)+1)\n            heappush(queue,')
    if check:
        src=src.replace('        if state not in distance', '''        if estimate(parent)>time-parent_time+estimate(state):
            violations.append((parent,state,parent_time,time,estimate(parent),estimate(state)))
        if state not in distance''').replace('        expanded+=1','        parent=state; parent_time=time\n        expanded+=1')
    if exhaustive:
        assert astar and check
        src=src.replace('    queue = [(estimate(start), 0, 0, start)]','    queue = [(0, 0, 0, start)]').replace('heappush(queue, (time+estimate(state), time, next(serial), state))','heappush(queue, (time, time, next(serial), state))').replace('            return Fraction(time),len(distance),expanded,peak,pushes','            continue').replace("    raise SimulationError('No feasible schedule')",'    return len(distance),expanded,peak,pushes')
    if check:
        src=src.replace('        if estimate(parent)>','        checks[0]+=1\n        if estimate(parent)>')
    ns=dict(vars(exact_module),defaultdict=defaultdict,violations=[],checks=[0]);exec(src,ns);return ns['exact_us'],ns

def main():
    fs=[build(s,a)[0] for s,a in [(False,False),(False,True),(True,False),(True,True)]]
    cases=[]
    for n in [2,4,6,8,10]:cases.append((f'read{n}',*case([[('A','R')]],{'A':n},[1],n,1)))
    cases += [('dirty_tail',*case([[('A','W')],[('B','R')],[('A','R')]],{'A':7,'B':4},[2,3,1],4,2)),('mixed',*case([[('A','RW')],[('B','W')],[('A','R'),('B','R')]],{'A':4,'B':3},[2,2,1],4,2))]
    for name,ts,cfg in cases:
        vals=[]
        for f in fs:
            t=time.perf_counter();r=f(ts,cfg);elapsed=time.perf_counter()-t
            tracemalloc.start();f(ts,cfg);_,mem=tracemalloc.get_traced_memory();tracemalloc.stop()
            vals.append([str(r[0]),*r[1:],round(elapsed*1000,3),mem])
        assert len({v[0] for v in vals})==1 and F(vals[0][0])==exact_us(ts,cfg)
        print(name,json.dumps(vals),flush=True)
    rng=Random(882); checker,ns=build(False,True,True); total=0
    for k in range(150):
        names='ABC'; sizes={a:rng.randint(1,4) for a in names};slots=rng.randint(2,5)
        rows=[[(a,rng.choice(['R','W','RW','RWC'])) for a in rng.sample(list(names),rng.randint(1,2))] for _ in range(rng.randint(2,5))]
        if any(sum((sizes[a]+1)//2 for a,_ in row)>slots for row in rows):continue
        ts,cfg=case(rows,sizes,[rng.randint(1,3) for _ in rows],slots,2,rng.choice([1,2]),rng.choice([1,2])); vals=[f(ts,cfg)[0] for f in fs];assert len(set(vals))==1
        checker(ts,cfg);total+=1
        if ns['violations']:
            print('CONSISTENCY_COUNTER',k,rows,sizes,slots,ns['violations'][0],flush=True);ns['violations'].clear()
    print('random completed',total,flush=True)
if __name__=='__main__':main()
