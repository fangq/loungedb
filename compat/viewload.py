#!/usr/bin/env python3
"""Concurrent view builds and busy view updates, with a reader timing plain document GETs:
    python3 compat/viewload.py <port>   (a server with admin adm:pass on 127.0.0.1:<port>)
"""
import http.client, json, time, sys, base64, threading
port=int(sys.argv[1]); AUTH="Basic "+base64.b64encode(b"adm:pass").decode()
def conn(): return http.client.HTTPConnection("127.0.0.1",port,timeout=600)
def req(c,m,p,b=None):
    c.request(m,p,body=b,headers={"Authorization":AUTH,"Content-Type":"application/json"}); r=c.getresponse(); return r.status, r.read()
c=conn(); req(c,"PUT","/d")
for k in range(4):
    docs=[{"_id":f"x{k}{i:05d}","n":i,"name":f"s{i}","meta":{"a":[1,2,3],"b":"x"*200}} for i in range(10000)]
    req(c,"POST","/d/_bulk_docs",json.dumps({"docs":docs}).encode())
for v in range(8):
    req(c,"PUT",f"/d/_design/v{v}",json.dumps({"views":{"v":{"map":f"function(d){{ if (d.n % 8 == {v}) emit(d.n, d.name); }}"}}}).encode())
lat=[]; stop=False
def monitor():
    c=conn()
    while not stop:
        t=time.time(); req(c,"GET","/d/x000001"); lat.append((time.time()-t)*1000); time.sleep(0.002)
def build(v,out):
    c=conn(); t=time.time(); req(c,"GET",f"/d/_design/v{v}/_view/v?limit=1"); out.append(time.time()-t)
def busy(v,out):
    c=conn()
    for i in range(40):
        req(c,"POST","/d/_bulk_docs",json.dumps({"docs":[{"_id":f"u{v}-{i}-{j}","n":j,"name":"u"} for j in range(20)]}).encode())
        t=time.time(); req(c,"GET",f"/d/_design/v{v}/_view/v?limit=1"); out.append((time.time()-t)*1000)
mt=threading.Thread(target=monitor); mt.start()
time.sleep(0.5); base=sorted(lat); lat.clear()
out=[]; ts=[threading.Thread(target=build,args=(v,out)) for v in range(8)]; t0=time.time(); [t.start() for t in ts]; [t.join() for t in ts]; wall=time.time()-t0
during_build=sorted(lat); lat.clear()
qs=[]; ts=[threading.Thread(target=busy,args=(v,qs)) for v in range(8)]; [t.start() for t in ts]; [t.join() for t in ts]
during_busy=sorted(lat); stop=True; mt.join(); qs.sort()
p=lambda a,q: round(a[int(len(a)*q)-1],2) if a else None
print(json.dumps({"8 builds of 40k docs, wall s":round(wall,2),"doc GET p50/p99 ms idle":[p(base,.5),p(base,.99)],
  "during builds":[p(during_build,.5),p(during_build,.99)],"during busy updates":[p(during_busy,.5),p(during_busy,.99)],
  "view query after a 20-doc write, p50/p99 ms":[p(qs,.5),p(qs,.99)]}))
