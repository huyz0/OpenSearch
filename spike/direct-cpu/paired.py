import sys,json,random,statistics as s,collections
random.seed(123)
for file in sys.argv[1:]:
 d=collections.defaultdict(dict)
 for line in open(file):
    a=json.loads(line)
    if a['rep']>=0:d[a['kind'],a['size']].setdefault(a['v'],{})[a['rep']]=a
 for k,t in d.items():
    print(file,k)
    for v,x in t.items():
        print(v,len(x),*[round(s.median(a[f] for a in x.values()),3) for f in ('rps','cpu_us','user_us','sys_us','p95')])
    for a,b in [('plain','corespike'),('corestock','corespike'),('corespike','fast'),('plain','fast'),('fallback','off'),('off','fast'),('plain','off')]:
        if a not in t or b not in t:continue
        assert t[a].keys()==t[b].keys()
        results=[]
        for f in ('rps','cpu_us'):
            x=[100*(t[b][i][f]/t[a][i][f]-1) for i in t[a]]
            z=sorted(s.median(random.choices(x,k=len(x))) for _ in range(5000))
            results.append('%.1f [%.1f,%.1f]'%(s.median(x),z[125],z[4874]))
        print(a,b,*results)
