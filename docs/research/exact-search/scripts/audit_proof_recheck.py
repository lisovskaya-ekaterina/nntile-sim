"""Check a genuine 3-Partition witness and an input-contract discrepancy."""
from audit_exact_small import *
from audit_exact_extensions import partition_case
from itertools import combinations

def partition_witness(weights,B):
    n=len(weights)
    def rec(remaining):
        if not remaining:return []
        a,*rest=remaining
        for pair in combinations(rest,2):
            group=(a,*pair)
            if sum(weights[j] for j in group)!=B:continue
            result=rec([j for j in rest if j not in pair])
            if result is not None:return [group]+result
        return None
    assert n%3==0 and sum(weights)==n//3*B and all(B/4<x<B/2 for x in weights)
    return rec(list(range(n)))

def explicit_schedule(weights,B,groups):
    ts,cfg,target=partition_case(weights,B)
    n=len(weights);S=max(weights);time=0;events=[];gpu=set();peak=0;hbytes=dbytes=0;idx=0
    def allocate(a):
        nonlocal peak
        assert a not in gpu;gpu.add(a);peak=max(peak,len(gpu)*S)
        events.append(Event('Memory','ALLOC',a+':0',None,time,time,len(gpu)*S))
    def drop(a):
        gpu.remove(a);events.append(Event('Memory','DROP',a+':0',None,time,time,len(gpu)*S))
    def compute(duration):
        nonlocal time,idx
        events.append(Event('Compute','COMPUTE',None,str(idx),time,time+duration,len(gpu)*S));idx+=1;time+=duration
    names=[f'A{j}' for j in range(n)]
    for a in names:allocate(a)
    compute(1);allocate('Z')
    for group in groups:
        start=time;compute(B);dstart=start
        for j in group:
            events.append(Event('D2H','SAVE',names[j]+':0',None,dstart,dstart+weights[j],len(gpu)*S));dstart+=weights[j];dbytes+=weights[j]
        assert dstart==time;compute(1)
    for a in names:drop(a)
    fill=[f'X{j}' for j in range(n)]
    for a in fill:allocate(a)
    compute(1)
    for a in fill+['Z']:drop(a)
    for a,b in zip(names,weights):
        gpu.add(a);peak=max(peak,len(gpu)*S);events.append(Event('H2D','LOAD',a+':0',None,time,time+b,len(gpu)*S));time+=b;hbytes+=b
    compute(1)
    assert time==target
    result=SimulationResult(events,time,peak,hbytes,dbytes,len(ts));errors,_=validate(ts,cfg,result);assert not errors,errors
    return time,len(events),peak

def main():
    for w in [[4,5,6,4,5,6],[4,4,4,6,6,6]]:
        B=15;groups=partition_witness(w,B);ts,cfg,target=partition_case(w,B)
        print('3PARTITION',w,'threshold',target,'witness',groups,flush=True)
        if groups is not None:print('VALIDATED_SCHEDULE',explicit_schedule(w,B,groups),flush=True)
        else:print('NO exact packing by exhaustive triple enumeration; reduction implies OPT > threshold',flush=True)
        try:exact_us(ts,cfg)
        except ValueError as ex:print('EXACT_LIMIT',str(ex),flush=True)
    ts,cfg=case([[('A','W'),('A','R')]],{'A':1},[1],1,1)
    r=SimulationResult([Event('H2D','LOAD','A:0',None,0,1,1),Event('Compute','COMPUTE',None,'0',1,2,1)],2,1,1,0,1)
    print('DUPLICATE_ACCESS',exact_us(ts,cfg),validate(ts,cfg,r),flush=True)
if __name__=='__main__':main()
