# SPDX-License-Identifier: Apache-2.0
from owners import *
index_name='/mixed-owners'
widths=[1024,61440,230400,393216]
for v in ports:
    req(v,'PUT',index_name,{'settings':{'number_of_shards':1,'number_of_replicas':0,'refresh_interval':'-1'},'mappings':{'dynamic':False}})
for start in range(0,64,16):
    payload=''.join(json.dumps({'index':{'_id':str(i)}})+'\n'+json.dumps(doc(widths[i%4],i),separators=(',',':'))+'\n' for i in range(start,start+16)).encode()
    for v in ports:assert not req(v,'POST',index_name+'/_bulk',payload)['errors']
for v in ports:
    for action in ['_refresh','_flush','_forcemerge?max_num_segments=1','_refresh']:req(v,'POST',index_name+'/'+action)
def read(v):
    hits=req(v,'POST',index_name+'/_search?request_cache=false',{'size':16,'query':{'match_all':{}}})['hits']['hits']
    assert len(hits)==16
    for x in hits:
        i=int(x['_id'])
        assert x['_source']==doc(widths[i%4],i)
    return [x['_id'] for x in hits]
assert read('main')==read('java')==read('spike')
snap()
if __name__=="__main__":
    import run as r
    r.request=lambda kind,s,k:('POST',index_name+'/_search?request_cache=false',json.dumps({'size':16,'from':k%48,'query':{'match_all':{}}}))
    for i in range(-2,6):
        for v in ['spike','java'][::1 if i%2==0 else -1]:run(v,'direct','mixed',i,320)
    snap()
