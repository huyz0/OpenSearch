import run as r,sys,json
r.ports={v:r.ports[v] for v in ('corespike','fast')}
s=65536
r.index=lambda s:'/pressure'

r.setup(s, 2048)
orig=r.request
def rq(kind,s,k):
 m,p,b=orig(kind,s,k)
 a=json.loads(b)
 a['query']['range']['seq']['gte']=16*(k%128)
 return m,p,json.dumps(a)
r.request=rq
def stats():
 a=r.req('fast','GET','/_plugins/accelerated/stats')
 print({k:r.find(a,k) for k in ['decoded_hits','decoded_misses','decoded_evictions','decoded_bytes','native_source_live']},file=sys.stderr,flush=True)
from measure import series
for v in r.ports:
 for k in [0,53,127]:r.check('direct',s,v,k)
stats()
series(['corespike','fast'],s,3,1536)
stats()
for v in r.ports:
 r.req(v,'POST','/pressure/_close')
stats()
v='fast'
r.req(v,'PUT','/revision',{'settings':{'number_of_shards':1,'number_of_replicas':0},'mappings':{'properties':{'seq':{'type':'long'},'payload':{'type':'keyword','ignore_above':256}}}})
for j in range(4):
 doc=r.doc(65536,j)
 r.req(v,'PUT','/revision/_doc/one?refresh=true',doc)
 for _ in range(3):
    hits=r.req(v,'POST','/revision/_search?request_cache=false',{'query':{'range':{'seq':{'gte':0}}}})['hits']['hits']
    assert len(hits)==1 and hits[0]['_source']==doc
r.req(v,'DELETE','/revision/_doc/one?refresh=true')
assert not r.req(v,'POST','/revision/_search?request_cache=false',{'query':{'range':{'seq':{'gte':0}}}})['hits']['hits']
r.req(v,'POST','/revision/_close')
stats()
print('refresh/update/delete OK',file=sys.stderr)
