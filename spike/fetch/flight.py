# SPDX-License-Identifier: Apache-2.0
from metrics import *
ports['heap']=19273
for v in ports:
    run(v,"direct",65536,-1,512)
    pid=(home/'nodes'/v/'pid').read_text().strip()
    subprocess.run(['jcmd',pid,'GC.run'],check=True,stdout=sys.stderr)
    time.sleep(.7)
    run(v,"direct",65536,0,2400,True)
print(metrics(),file=sys.stderr)
