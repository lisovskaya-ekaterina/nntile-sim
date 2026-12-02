"""Budget-certificate prototype in a private namespace; no repo writes."""
from audit_exact_small import *

def bounded_variant():
    src=inspect.getsource(exact_module.exact_us)
    src=src.replace('return Fraction(time)','return ("OPTIMAL", Fraction(time), Fraction(time))')
    src=src.replace("raise RuntimeError('Exact search state budget exhausted')",'return ("BUDGET", Fraction(time), serial_ub(tasks, config))')
    ns=dict(vars(exact_module)); ns['serial_ub']=serial_ub; exec(src,ns);return ns['exact_us']

def serial_ub(tasks,cfg):
    # Feasible sequential policy: load each read, compute, save each write, discard all.
    # Redundant final saves only enlarge the upper bound.
    ans=F(0)
    for t in tasks:
        ans+=F(str(t.duration_us));r={a.handle:a.size_bytes for a in t.accesses if a.reads_previous_value};w={a.handle:a.size_bytes for a in t.accesses if a.writes_value}
        ans+=F(sum(r.values()))/F(str(cfg.h2d_bytes_per_us))+F(sum(w.values()))/F(str(cfg.d2h_bytes_per_us))
    return ans

def main():
    solve=bounded_variant();rng=Random(620);statuses=Counter();n=0
    for k in range(100):
        names='ABC';slots=rng.randint(1,3);sizes={a:rng.randint(1,3) for a in names}
        rows=[[(a,rng.choice(['R','W','RW'])) for a in rng.sample(list(names),rng.randint(1,min(2,slots)))] for _ in range(rng.randint(3,6))]
        ts,cfg=case(rows,sizes,[rng.choice([0,1,2,3]) for _ in rows],slots,3,rng.choice([1,2]),rng.choice([1,2]));opt=exact_us(ts,cfg)
        for budget in (1,5,20,50,100):
            status,lb,ub=solve(ts,cfg,max_states=budget); assert lb<=opt<=ub,(status,lb,opt,ub);statuses[status]+=1;n+=1
    print('BUDGET_CERTIFICATES',n,dict(statuses),'violations',0)
    ts,cfg=case([[('A','W')],[('B','W')],[('A','R')]],{'A':2,'B':1},[1,1,1],1,2,1,1)
    opt=exact_us(ts,cfg);print('BUDGET_EXAMPLE','opt',opt)
    for b in (1,5,10,20,50):print(b,solve(ts,cfg,max_states=b))
if __name__=='__main__':main()
