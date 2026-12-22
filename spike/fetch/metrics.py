# SPDX-License-Identifier: Apache-2.0
from run import *
def metrics():
    d=req("spike","GET","/_plugins/accelerated/stats")
    return {k:find(d,"native_source_"+k) for k in ("wraps","bytes","live","peak","fallbacks")}
if __name__=="__main__":print(metrics())
