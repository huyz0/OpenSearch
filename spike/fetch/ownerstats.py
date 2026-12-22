# SPDX-License-Identifier: Apache-2.0
import statistics as st,json,random,sys
data=[json.loads(x) for f in sys.argv[1:] for x in open(f) if x.strip()]
rng=random.Random(91)
for s in (1024,65536,'mixed'):
 for k in ('search','direct','mget','get'):
    d=[[x for x in data if x['size']==s and x['kind']==k and x['v']==v and x['rep']>=0] for v in ('spike','java')]
    if not d[0] or len(d[0])!=len(d[1]):continue
    changes=[100*(b['rps']/a['rps']-1) for a,b in zip(*d)]
    for a,b in zip(*d):
        for v in (a,b):
            assert v['paths']==[v['n'] if k=='direct' else 0,v['n']*(1 if k=='get' else 16)],v
        assert a['rep']==b['rep'] and abs(a['bytes']-b['bytes'])<=a['n']*4
    ci=sorted(st.median(rng.choices(changes,k=len(changes))) for _ in range(5000))
    def med(f):return [st.median(x[f] for x in v) for v in d]
    print(s,k,len(changes),'%.0f %.0f %+.1f [%.1f,%.1f] cpu %.0f %.0f p95 %.3f %.3f'%(*med('rps'),st.median(changes),ci[125],ci[4874],*med('cpu_us'),*med('p95')))
