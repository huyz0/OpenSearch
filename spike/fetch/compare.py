# SPDX-License-Identifier: Apache-2.0
import json,random,sys,statistics as st
from collections import defaultdict
rng=random.Random(183)
for file in sys.argv[1:]:
    rows=defaultdict(dict)
    for line in open(file):
        d=json.loads(line)
        rep=d['rep']
        if rep<0:continue
        if 'variant' in d:
            v,case,r=d['variant'],d['case'],d['dps']
            assert d['docs']==d['accelerated'] and d['fallback']==0
        else:
            v,case,r=d['v'],d['kind']+str(d['size']),d['rps']
            assert d['paths']==[d['n'] if d['kind']=='direct' else 0,d['n']*(1 if d['kind']=='get' else 16)],d
        rows[case][(rep,v in ('legacy','spike'))]=(r,d['cpu_us'],d['p95'])
    for case,obs in rows.items():
        pairs=[(a,obs[(i,True)]) for (i,u),a in obs.items() if not u and (i,True) in obs]
        if not pairs:continue
        changes=[100*(b[0]/a[0]-1) for a,b in pairs]
        ci=sorted(st.median(rng.choices(changes,k=len(pairs))) for _ in range(5000))
        def med(j):return [st.median(x[i][j] for x in pairs) for i in (0,1)]
        print(file,case,len(pairs),'%.0f %.0f %+.1f [%.1f,%.1f] cpu %.1f %.1f p95 %.3f %.3f'%(*med(0),st.median(changes),ci[125],ci[4874],*med(1),*med(2)))
