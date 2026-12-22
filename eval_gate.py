import pathlib
import sys

sys.path.insert(0,str(pathlib.Path(__file__).parent/"src"))
from replication_sharding.core import Primary, Replica, read_after_write

p=Primary(); r=Replica("replica-1"); p.replicas=[r]
v=p.write("seat:B12","sold:fan-9",mode="async")
assert r.read("seat:B12") is None
out=read_after_write(p,r,"seat:B12",v); assert out["value"]=="sold:fan-9"
print("PASS read-after-write never serves stale replica value (buyer sees own purchase)")
r.catch_up(); assert r.read("seat:B12")=="sold:fan-9"
print("PASS replica converges after catch-up")
print("EVAL GATE: PASS")
