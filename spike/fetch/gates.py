# SPDX-License-Identifier: Apache-2.0
import run as f, bench as b
from pathlib import Path
import sys,os,subprocess,time,json
ports=dict(stock=19301,legacy=19302,hard=19303,spike=19304)
group,mode=sys.argv[1:3]
pair=['stock','legacy'] if group=='stock' else ['hard','spike']
f.ports=b.ports={v:ports[v] for v in pair}
def stats(v):
    d=f.req(v,'GET','/_plugins/accelerated/stats')
    return {k:f.find(d,k) for k in ('core_uid_reuse','core_owned_source','core_direct_response','native_source_wraps','native_source_live','native_source_fallbacks')}
def snap():
    for v in pair:print(v,stats(v),file=sys.stderr,flush=True)
def invoke(v,*args):
    pid=(f.home/'nodes'/v/'pid').read_text().strip()
    subprocess.run(['jcmd',pid,*args],check=True,stdout=sys.stderr)
def ingest(v,kind,n,i):
    size,batch,_,_=b.cases[kind]
    b.run(v,kind,b.payload(size,batch,n,kind),i)
def profile(v,kind,fn):
    invoke(v,'GC.run')
    invoke(v,'JFR.start','name=compat','settings='+str(Path('detailed.jfc').resolve()))
    try:
        time.sleep(.6)
        fn()
        time.sleep(.6)
    finally:
        invoke(v,'JFR.stop','name=compat','filename='+str(f.home/'nodes'/v/'logs'/(kind+'-'+v+'.jfr')))
snap()
if mode=='setup':
    for s in f.sizes:f.setup(s)
if mode in ['setup','check']:
    for s in f.sizes:
        for kind in f.kinds:
            for suffix in ('','&pretty=true','&_source_includes=seq','&_source=false','&filter_path=_id,_source,hits.hits._id,hits.hits._source,docs._id,docs._source'):
                assert f.check(kind,s,pair[0],17,suffix)==f.check(kind,s,pair[1],17,suffix)
            for v in pair:f.run(v,kind,s,0,16)
    for v in pair:
        for kind in ['small','explicit','large']:ingest(v,kind,8,0)
    d=stats(pair[1])
    for key in ['core_uid_reuse','core_owned_source','core_direct_response']:assert d[key]==(group=='spike'),d
    assert (d['native_source_wraps']>0)==(group=='spike'),d
    assert d['native_source_live']==0
    print('PASS',flush=True)
if mode=='bench':
    for kind,n in [('small',56),('explicit',56),('large',16)]:
        size,batch,_,_=b.cases[kind]
        p=b.payload(size,batch,n,kind)
        for i in range(-2,6):
            for v in pair[::1 if i%2==0 else -1]:b.run(v,kind,p,i)
    for kind,s,n in [('direct',1024,1800),('search',65536,512),('mget',65536,512),('get',65536,2304),('direct',65536,768)]:
        for i in range(-2,6):
            for v in pair[::1 if i%2==0 else -1]:f.run(v,kind,s,i,n)
if mode=='profile':
    for v in pair:
        p=b.payload(1024,500,200,'explicit')
        profile(v,'ingest',lambda:b.run(v,'explicit',p,0))
        f.run(v,'direct',65536,-1,256)
        profile(v,'fetch',lambda:f.run(v,'direct',65536,0,1600))
snap()
if mode=='confirm':
    p=b.payload(65536,64,64,'large')
    for i in range(-2,8):
        for v in pair[::1 if i%2==0 else -1]:b.run(v,'large',p,i)
    del p
    p=b.payload(1024,500,240,'explicit')
    for i in range(-1,6):
        for v in pair[::1 if i%2==0 else -1]:b.run(v,'explicit',p,i)
    for j in range(2):
        for v in pair[::1 if j%2==0 else -1]:
            profile(v,'uid'+str(j),lambda:b.run(v,'explicit',p,j))
    snap()
    if group=='spike':
        for kind in ['direct','search']:
            for i in range(-1,8):
                for v in pair[::1 if i%2==0 else -1]:f.run(v,kind,65536,i,1280)
        snap()
if mode=='directprofile':
    for j in range(2):
        for v in pair[::1 if j%2==0 else -1]:
            f.run(v,'direct',65536,-1,512)
            profile(v,'direct'+str(j),lambda:f.run(v,'direct',65536,0,3600))
    snap()
if mode=='release':
    for kind,n in [('small',64),('explicit',96),('large',32)]:
        size,batch,_,_=b.cases[kind]
        p=b.payload(size,batch,n,kind)
        for i in range(-2,6):
            for v in pair[::1 if i%2==0 else -1]:b.run(v,kind,p,i)
        del p
    for kind,s,n in [('direct',1024,2000),('direct',65536,1024)]:
        for i in range(-3,8):
            for v in pair[::1 if i%2==0 else -1]:f.run(v,kind,s,i,n)
    snap()
if mode=='releaseprofile':
    p=b.payload(1024,500,240,'explicit')
    for v in pair:
        profile(v,'bulkfinal',lambda:b.run(v,'explicit',p,0))
        f.run(v,'direct',65536,-1,512)
        profile(v,'sendfinal',lambda:f.run(v,'direct',65536,0,3200))
    snap()
