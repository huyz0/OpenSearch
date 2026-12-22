# SPDX-License-Identifier: Apache-2.0
from metrics import *
ports['heap']=19273
order=['main','heap','spike']
def snap(): print(metrics(),file=sys.stderr,flush=True)
snap()
for s,n in [(1024,2400),(65536,1280)]:
    for i in range(-3,8):
        variants=order if s==65536 else ['main','spike']
        offset=i//2%len(variants)
        variants=variants[offset:]+variants[:offset]
        for v in variants[::1 if i%2==0 else -1]:
            run(v,'direct',s,i,n)
    snap()
