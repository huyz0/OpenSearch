# SPDX-License-Identifier: Apache-2.0
from run import *
def verify(k):
    kind=kinds[k%4]
    for s in sizes:
        a,b=[check(kind,s,v,k*34+3) for v in ports]
        assert a==b
with cf.ThreadPoolExecutor(8) as pool:
    list(pool.map(verify,range(80)))
for v in ports:
    ids=[str(i) for i in range(300)]
    r=req(v,'POST',index(1024)+'/_mget?realtime=false',{'ids':ids})
    assert [d['_id'] for d in r['docs']]==ids
    for hit in r['docs']:assert hit['_source']==doc(1024,int(hit['_id']))
print('PASS: concurrent source and id verification, 300-hit mixed fallback')
