import run as r,json,sys
vs=['plain','fast']
n=131072
url='/compute'
for v in vs:
 r.req(v,'PUT',url,{'settings':{'number_of_shards':1,'number_of_replicas':0,'refresh_interval':'-1','queries.cache.enabled':False},'mappings':{'properties':{'x':{'type':'long'},'y':{'type':'long'}}}})
def vals(i):return (i*25937)%n,(i*97541)%n
for i in range(0,n,4096):
 data=''.join('{"index":{}}\n{"x":%d,"y":%d}\n'%vals(j) for j in range(i,i+4096)).encode()
 for v in vs:assert not r.req(v,'POST',url+'/_bulk',data)['errors']
for v in vs:
 for a in ['_refresh','_flush','_forcemerge?max_num_segments=1','_refresh']:r.req(v,'POST',url+'/'+a)
 assert r.req(v,'GET',url+'/_count')['count']==n
def request(kind,s,k):
 a=(k*307)%65536
 return 'POST',url+'/_search?request_cache=false',json.dumps({'size':0,'track_total_hits':True,'query':{'bool':{'filter':[{'range':{'x':{'gte':a}}},{'range':{'y':{'lt':a+65536}}}]}}})
r.request=request
for k in [0,7,131,377,4200]:
 a=(k*307)%65536
 count=sum(x>=a and y<a+65536 for x,y in map(vals,range(n)))
 for v in vs:
    d=r.req(v,*request('',n,k))
    assert d['hits']['total']=={'value':count,'relation':'eq'},d
print('verified counts',file=sys.stderr,flush=True)
for v in vs:r.run(v,'bool',n,-1,1200)
for i in range(6):
 for v in vs[::1 if i%2 else -1]:r.run(v,'bool',n,i,800)

for i in range(6):
 for v in vs[::1 if i%2 else -1]:r.run(v,'bool',n,i,4000)
