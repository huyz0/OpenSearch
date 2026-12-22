# SPDX-License-Identifier: Apache-2.0
from metrics import *
import socket,struct
def large():
    s=socket.socket()
    s.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,4096)
    s.settimeout(20)
    s.connect(('127.0.0.1',19272))
    data=b'{"size":96,"query":{"match_all":{}}}'
    s.sendall(b'POST /src-65536/_search?request_cache=false HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: '+str(len(data)).encode()+b'\r\n\r\n'+data)
    return s
print('before',metrics(),flush=True)
clients=[]
try:
    for _ in range(26):
        clients.append(large())
    time.sleep(3)
    print('stalled',metrics(),flush=True)
    a=check('direct',65536,'spike',11)
    assert a==check('direct',65536,'main',11)
finally:
    for s in clients:
        s.setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,struct.pack('ii',1,0))
        s.close()
for _ in range(60):
    time.sleep(.25)
    if metrics()['live']==0:break
print('after',metrics(),flush=True)
assert metrics()['live']==0
assert check('direct',65536,'spike',12)==check('direct',65536,'main',12)
