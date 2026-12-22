import run as r
from measure import measure, series
r.ports = dict(fallback=19320, off=19322, plain=19316, fast=19318)
for v in r.ports:
    for k in (0,31,117,911):
        assert r.check('direct',65536,v,k) == r.check('direct',65536,'plain',k)
for _ in range(3):
    for v in r.ports:
        measure(v,65536,0,4096,-1)
series(list(r.ports),65536,0,2304)
