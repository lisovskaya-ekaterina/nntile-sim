"""Repeated timings (untraced), Python heap and process RSS in fresh workers."""
from audit_symmetry import *
import multiprocessing as mp, resource, sys, gc, platform

def cases():
    return {'read10':case([[('A','R')]],{'A':10},[1],10,1), 'dirty_tail':case([[('A','W')],[('B','R')],[('A','R')]],{'A':7,'B':4},[2,3,1],4,2), 'mixed':case([[('A','RW')],[('B','W')],[('A','R'),('B','R')]],{'A':4,'B':3},[2,2,1],4,2)}
def worker(name, sym, astar, q):
    ts,cfg=cases()[name];f,_=build(sym,astar);gc.collect();base=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    result=f(ts,cfg);peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    q.put((str(result[0]),base,peak))
def main():
    print(sys.version,platform.platform(),flush=True)
    for name,(ts,cfg) in cases().items():
        for sym,astar in [(False,False),(False,True),(True,False),(True,True)]:
            f,_=build(sym,astar);f(ts,cfg);times=[]
            for _ in range(7):
                t=time.perf_counter();result=f(ts,cfg);times.append((time.perf_counter()-t)*1000)
            # RSS measured independently in a new spawn worker, never with tracemalloc.
            ctx=mp.get_context('spawn');q=ctx.Queue();p=ctx.Process(target=worker,args=(name,sym,astar,q));p.start();p.join();assert p.exitcode==0
            r=q.get()
            print(name,sym,astar,'median_ms',round(statistics.median(times),3),'range_ms',round(min(times),3),round(max(times),3),'rss_base_peak_KiB',r[1:],flush=True)
if __name__=='__main__':main()
