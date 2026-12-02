"""Independent Set reduction; standalone, no repository changes."""
from audit_exact_small import *
from itertools import combinations

def instance(n,edges,k):
    names=[f'A{j}' for j in range(n)]; e=len(edges); C=e+2
    H=n*(e+1); L=C+H+1
    rows=[[(a,'W') for a in names]]
    for u,v in edges:rows.append([(a,'R') for j,a in enumerate(names) if j not in (u,v)]+[('Z','W')])
    rows.append([(a,'R') for a in names])
    # Config expects bytes/us. To represent duration L exactly with integer rates,
    # set BOTH reserve and payload to L, H2D speed L, D2H speed 1.
    ts,cfg=case(rows,dict.fromkeys(names+['Z'],L),[1]*C,n,L,L,1)
    return ts,cfg,(n-k)*L+C+H,L

def alpha(n,edges):
    return max(len(S) for r in range(n+1) for S in combinations(range(n),r) if not any(u in S and v in S for u,v in edges))

def main():
    cases=[(2,[(0,1)]),(3,[(0,1),(1,2)]),(3,[(0,1),(1,2),(0,2)]),(4,[(0,1),(1,2),(2,3),(3,0)]),(4,[(0,1),(0,2),(0,3)]),(4,list(combinations(range(4),2)))]
    for n,E in cases:
        a=alpha(n,E);ts,cfg,T,L=instance(n,E,a);opt=exact_us(ts,cfg); assert opt<=T and opt>T-L
        print(n,E,'alpha',a,'D_duration',L,'OPT',opt,'YES_threshold',T,'NO_threshold',T-L,flush=True)
if __name__=='__main__':main()
