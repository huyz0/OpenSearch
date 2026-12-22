import run as r,sys,subprocess,json
def measure(v,s,m,n,i,w=4):
 pid=int((r.home/'nodes'/v/'pid').read_text())
 before=r.counters(v)
 c=r.cpu(pid)
 rate,p95=map(float,subprocess.check_output(['./http',*map(str,(r.ports[v],n,max(0,i),w,s,m))]).split())
 t=(r.cpu(pid)-c)*1e6/n
 delta=[a-b for a,b in zip(r.counters(v),before)]
 print(json.dumps(dict(v=v,kind=['direct','ids','count','pressure'][m],size=s,n=n,workers=w,rep=i,rps=rate,p95=p95,cpu_us=t.real+t.imag,user_us=t.real,sys_us=t.imag,paths=delta)),flush=True)
def series(vs,s,m,n,w=4):
 for v in vs:measure(v,s,m,n*2,-1,w)
 for i in range(len(vs)*2):
    k=i//2
    order=vs[k:]+vs[:k]
    for v in (order[::-1] if i%2 else order):measure(v,s,m,n,i,w)
if __name__=='__main__':
 for args in [(65536,0,2048),(65536,2,9000),(65536,1,3600),(1024,0,5200)]:
    series(sys.argv[1:],*args)
