# SPDX-License-Identifier: Apache-2.0
from run import *
ports["java"]=19274
def metrics(v):
    d=req(v,"GET","/_plugins/accelerated/stats")
    return {k:find(d,k) for k in ("native_source_wraps","native_source_bytes","native_source_live","native_source_peak","native_source_fallbacks","java_source_encoded","java_source_retries","java_source_oversize")}
def snap():
    for v in ["spike","java"]:print(v,metrics(v),file=sys.stderr,flush=True)
def verify():
    snap()
    for s in sizes:
        for k in [0,17,201]:
            for suffix in ('','&pretty=true','&_source_includes=seq','&_source=false'):
                assert check('direct',s,'main',k,suffix)==check('direct',s,'spike',k,suffix)==check('direct',s,'java',k,suffix)
    def compare(k):
        assert check('direct',65536,'java',k)==check('direct',65536,'main',k)
    with cf.ThreadPoolExecutor(8) as pool:list(pool.map(compare,range(40)))
    snap()
if __name__=="__main__":
    if sys.argv[1]=='check':verify()
    if sys.argv[1]=='bench':
        snap()
        for s,n in [(1024,2400),(65536,1280)]:
            for rep in range(-3,8):
                for v in ['spike','java'][::1 if rep%2==0 else -1]:
                    run(v,'direct',s,rep,n)
            snap()
    if sys.argv[1]=='profile':
        for v in ['spike','java']:
            for s in sizes:
                run(v,'direct',s,-1,512)
                pid=(home/'nodes'/v/'pid').read_text().strip()
                subprocess.run(['jcmd',pid,'GC.run'],check=True,stdout=sys.stderr)
                time.sleep(.7)
                run(v,'direct',s,0,6000 if s==1024 else 2400,True)
                path=home/'nodes'/v/'logs'/('direct-'+v+'.jfr')
                path.rename(path.with_name('owner-'+v+'-'+str(s)+'.jfr'))
        snap()
