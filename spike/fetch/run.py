# SPDX-License-Identifier: Apache-2.0
import concurrent.futures as cf
import http.client, json, os, random, statistics as st, sys, time, subprocess, threading
from pathlib import Path
ports={'main':19271,'spike':19272}
home=Path(os.environ['NODE_HOME'])
tick=os.sysconf('SC_CLK_TCK')
sizes=[1024,65536]
def index(s):return '/src-'+str(s)
def doc(s,i):
    return {'seq':i,'payload':random.Random(i).randbytes(s//2).hex()}
def conn(v):return http.client.HTTPConnection('127.0.0.1',ports[v],timeout=120)
def call(h,m,p,b=None):
    h.request(m,p,b,{'Content-Type':'application/x-ndjson' if '_bulk' in p else 'application/json'})
    r=h.getresponse()
    raw=r.read()
    if r.status>=300:raise RuntimeError((p,r.status,raw[:512]))
    return raw
def req(v,m,p,b=None):
    h=conn(v)
    try:return json.loads(call(h,m,p,json.dumps(b) if isinstance(b,dict) else b))
    finally:h.close()
def setup(s):
    for v in ports:
        req(v,'PUT',index(s),{'settings':{'number_of_shards':1,'number_of_replicas':0,'refresh_interval':'-1'},'mappings':{'properties':{'seq':{'type':'long'},'payload':{'type':'keyword','ignore_above':256}}}})
    for k in range(0,1024,64):
        body=''.join(json.dumps({'index':{'_id':str(i)}})+'\n'+json.dumps(doc(s,i),separators=(',',':'))+'\n' for i in range(k,k+64)).encode()
        for v in ports:assert not req(v,'POST',index(s)+'/_bulk',body)['errors']
    for v in ports:
        for action in ['_refresh','_flush','_forcemerge?max_num_segments=1','_refresh']:
            req(v,'POST',index(s)+'/'+action)
        assert req(v,'GET',index(s)+'/_count')['count']==1024
def find(d,k):
    if isinstance(d,dict):
        if k in d:return d[k]
        for x in d.values():
            a=find(x,k)
            if a is not None:return a
    if isinstance(d,list):
        for x in d:
            a=find(x,k)
            if a is not None:return a
def counters(v):
    d=req(v,'GET','/_plugins/accelerated/stats')
    return [find(d,k) for k in ('direct_searches','accelerated_fetches')]
def request(kind,s,k):
    start=(k*17)%1008
    base=index(s)
    if kind=='get':return 'GET',base+'/_doc/'+str(start)+'?realtime=false',None
    if kind=='mget':return 'POST',base+'/_mget?realtime=false',json.dumps({'ids':list(map(str,range(start,start+16)))})
    b={'size':16,'query':{'range':{'seq':{'gte':start}}}}
    if kind=='search':b['version']=True
    return 'POST',base+'/_search?request_cache=false',json.dumps(b)
def check(kind,s,v,k,suffix=''):
    m,p,b=request(kind,s,k)
    d=req(v,m,p+suffix,b)
    hits=[d] if kind=='get' else d['docs'] if kind=='mget' else d['hits']['hits']
    assert len(hits)==(1 if kind=='get' else 16)
    for hit in hits:
        i=int(hit['_id'])
        expected=doc(s,i)
        if 'includes' in suffix:del expected['payload']
        if '_source=false' in suffix:assert '_source' not in hit
        else:assert hit['_source']==expected
    return [x['_id'] for x in hits]
def cpu(pid):
    a=Path('/proc/%d/stat'%pid).read_text().rsplit(')',1)[1].split()
    return (int(a[11])+int(a[12]))/tick
def run(v,kind,s,rep,n,profile=False):
    pid=int((home/'nodes'/v/'pid').read_text())
    requests=[request(kind,s,i+rep*113) for i in range(n)]
    before=counters(v)
    ready=threading.Barrier(5)
    def worker(k):
        h=conn(v)
        h.connect()
        ready.wait(timeout=10)
        ts=[];nb=0
        try:
            for args in requests[k::4]:
                t=time.perf_counter()
                nb+=len(call(h,*args))
                ts.append((time.perf_counter()-t)*1000)
        finally:h.close()
        return ts,nb
    if profile:
        subprocess.run(['jcmd',str(pid),'JFR.start','name=fetch','settings='+str(Path('detailed.jfc').resolve())],check=True,stdout=sys.stderr)
        time.sleep(.6)
    with cf.ThreadPoolExecutor(4) as pool:
        jobs=[pool.submit(worker,k) for k in range(4)]
        c=cpu(pid);start=time.perf_counter();ready.wait(timeout=10)
        results=[j.result() for j in jobs]
        sec=time.perf_counter()-start;cost=cpu(pid)-c
    if profile:
        time.sleep(.6)
        dest=home/'nodes'/v/'logs'/(kind+'-'+v+'.jfr')
        subprocess.run(['jcmd',str(pid),'JFR.stop','name=fetch','filename='+str(dest)],check=True,stdout=sys.stderr)
    ts=sorted(t for x,_ in results for t in x)
    delta=[a-b for a,b in zip(counters(v),before)]
    print(json.dumps(dict(v=v,kind=kind,size=s,rep=rep,n=n,seconds=sec,rps=n/sec,p95=ts[int(.95*n)],cpu_us=1e6*cost/n,bytes=sum(x for _,x in results),paths=delta)),flush=True)
kinds=['search','direct','mget','get']
if __name__=='__main__':
    mode=sys.argv[1]
    for s in sizes:
        if mode=='setup':setup(s)
        for kind in kinds:
            if mode in ('check','setup'):
                for suffix in ('','&pretty=true','&_source_includes=seq','&_source=false','&filter_path=_id,_source,hits.hits._id,hits.hits._source,docs._id,docs._source'):
                    assert check(kind,s,'main',27,suffix)==check(kind,s,'spike',27,suffix)
                for v in ports:run(v,kind,s,0,32)
            if mode=='bench' or (mode=='long' and s==65536):
                n=(2400 if s==1024 else 1600) if kind=='get' else (1200 if s==1024 else 256)
                if mode=='long':n=7000 if kind=='get' else 1280
                for rep in range(-1 if mode=='long' else -3,8):
                    for v in list(ports)[::1 if rep%2==0 else -1]:run(v,kind,s,rep,n)
            if mode=='profile' and s==65536:
                for v in ports:
                    run(v,kind,s,-1,512)
                    run(v,kind,s,0,14000 if kind=='get' else 2400,True)
