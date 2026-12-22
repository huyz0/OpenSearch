# SPDX-License-Identifier: Apache-2.0
"""Compare two local OpenSearch 3.9.0 + accelerated-search nodes. Use dedicated scratch nodes."""
import concurrent.futures as cf
import http.client, json, os, random, statistics as st, sys, time, subprocess
from pathlib import Path

ports = {'main':19271, 'spike':19272}
tick = os.sysconf('SC_CLK_TCK')
home = Path(os.environ['NODE_HOME'])
rng = random.Random(227)
alphabet = '0123456789abcdef'
filler = ''.join(rng.choices(alphabet, k=262144))
cases = {'small':(1024,500,4,200), 'explicit':(1024,500,4,200), 'large':(65536,64,4,64)}
def req(v,m,path,body=None,conn=None):
    h = conn or http.client.HTTPConnection('127.0.0.1', ports[v], timeout=120)
    bulk = isinstance(body, bytes)
    h.request(m, path, body if bulk or body is None else json.dumps(body), {'Content-Type':'application/x-ndjson' if bulk else 'application/json'})
    r=h.getresponse()
    raw=r.read()
    if not conn: h.close()
    if r.status >= 300: raise RuntimeError((path, r.status, raw[:1200]))
    data=json.loads(raw)
    if data.get('errors'): raise RuntimeError(str(data)[:1200])
    return data
def source(i,size):
    s=('{"seq":%d,"group":"g%03d","payload":"' % (i,i%128))
    return (s+filler[(i*997)%196608:(i*997)%196608+size-len(s)-2]+'"}').encode()
def payload(size,batch,n,case):
    return [b''.join(((b'{"index":{"_id":"doc-%012d"}}\n'%j) if case=='explicit' else b'{"index":{}}\n')+source(j,size)+b'\n' for j in range(i*batch,(i+1)*batch)) for i in range(n)]
def find(d,key):
    if isinstance(d,dict):
        if key in d: return d[key]
        for val in d.values():
            a=find(val,key)
            if a is not None: return a
    if isinstance(d,list):
        for item in d:
            a=find(item,key)
            if a is not None: return a
def counters(v):
    obj=req(v,'GET','/_plugins/accelerated/stats')
    a=find(obj,'source_parsing')
    if a is None: raise RuntimeError(str(obj)[:1000])
    j=next(iter(req(v,'GET','/_nodes/_local/stats/jvm')['nodes'].values()))['jvm']
    return [a['accelerated'],a['fallback'],sum(x['collection_time_in_millis'] for x in j['gc']['collectors'].values())]
def cpu(pid):
    t=Path('/proc/%s/stat'%pid).read_text().rsplit(')',1)[1].split()
    return (int(t[11])+int(t[12]))/tick
def run(v,case,p,rep,profiling=False):
    size,batch,clients,_=cases[case]
    pid=int((home/'nodes'/v/'pid').read_text())
    index='/bulkbench-'+str(time.time_ns())
    count=batch*len(p)
    props={'seq':{'type':'long'},'group':{'type':'keyword','ignore_above':256},'payload':{'type':'keyword','ignore_above':256}}
    config={'settings':{'number_of_shards':1,'number_of_replicas':0,'refresh_interval':'-1',
        'index.translog.durability':'request','index.engine.accelerated_source_parsing':True},
        'mappings':{'dynamic':'strict','properties':props}}
    req(v,'PUT',index,config)
    def worker(k):
        conn=http.client.HTTPConnection('127.0.0.1',ports[v],timeout=120)
        conn.connect()
        results=[]
        for data in p[k::clients]:
            start=time.perf_counter()
            r=req(v,'POST',index+'/_bulk?filter_path=errors,took,items.*.error',data,conn)
            assert r['errors'] is False
            results.append((1000*(time.perf_counter()-start),r['took']))
        conn.close()
        return results
    if profiling:
        subprocess.run(['jcmd',str(pid),'JFR.start','name=bulk','settings=profile'],check=True,stdout=sys.stderr)
    before=counters(v)
    c=cpu(pid)
    start=time.perf_counter()
    with cf.ThreadPoolExecutor(clients) as pool:
        res=sum(pool.map(worker, range(clients)),[])
    elapsed=time.perf_counter()-start
    cost=cpu(pid)-c
    after=counters(v)
    if profiling:
        dest=home/'nodes'/v/'logs'/(case+'.jfr')
        subprocess.run(['jcmd',str(pid),'JFR.stop','name=bulk','filename='+str(dest)],check=True,stdout=sys.stderr)
    a,f,g=[x-y for x,y in zip(after,before)]
    assert (a,f)==(count,0),(v,a,f,count)
    req(v,'POST',index+'/_refresh')
    assert req(v,'GET',index+'/_count')['count']==count
    doc=req(v,'POST',index+'/_search',{'size':1,'query':{'term':{'seq':count-1}}})['hits']['hits'][0]['_source']
    assert doc==json.loads(source(count-1,size))
    req(v,'DELETE',index)
    print(json.dumps(dict(variant=v,case=case,rep=rep,docs=count,elapsed=elapsed,dps=count/elapsed,
        cpu_us=cost*1e6/count,gc_ms=g,accelerated=a,fallback=f,
        p50=st.median(t[0] for t in res),p95=sorted(t[0] for t in res)[int(.95*len(res))],took=st.median(t[1] for t in res))),flush=True)
