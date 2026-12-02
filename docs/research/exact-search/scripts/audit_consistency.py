"""Check every reachable edge (not only optimal-search prefixes) on small cases."""
from audit_symmetry import *
from itertools import product

def main():
    f,ns=build(False,True,True,True)
    cases=[]
    for modes in product('R W RW'.split(),repeat=3):
        for names in [('A','B','A'),('A','A','B'),('A','B','B')]:
            for slots in [1,2]:
                cases.append(case([[(a,m)] for a,m in zip(names,modes)],{'A':1,'B':2},[1,2,1],slots,2,1,1))
    rng=Random(3234)
    for _ in range(100):
        slots=rng.randint(2,3); rows=[[(a,rng.choice(['R','W','RW','RWC'])) for a in rng.sample(list('ABC'),rng.randint(1,2))] for _ in range(4)]
        cases.append(case(rows,{'A':1,'B':2,'C':2},[rng.randint(0,3) for _ in rows],slots,2,rng.choice([1,2]),rng.choice([1,2])))
    total=0;bad=0;states=0
    for ts,cfg in cases:
        n,*_=f(ts,cfg);states+=n;total+=1
        if ns['violations']:
            bad+=1;print('COUNTER',ts,cfg,ns['violations'][0]);ns['violations'].clear()
    print('cases',total,'states',states,'edges_checked',ns['checks'][0],'inconsistent_cases',bad)
if __name__=='__main__':main()
