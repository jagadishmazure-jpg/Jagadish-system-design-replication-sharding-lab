"""Replication lag, read-after-write, range vs hash sharding, hot shards."""
import hashlib
from collections import Counter
from dataclasses import dataclass, field


class ReplicaError(Exception): pass
@dataclass
class Primary:
    data: dict = field(default_factory=dict); version: int = 0
    replicas: list = field(default_factory=list)
    def write(self,key,value,mode="async"):
        if mode not in ("sync","async"): raise ReplicaError(f"unknown mode {mode}")
        self.version+=1; self.data[key]=(value,self.version)
        if mode=="sync":
            for r in self.replicas: r.apply(key,value,self.version)
        else:
            for r in self.replicas: r.pending.append((key,value,self.version))
        return self.version
    def read(self,key):
        item=self.data.get(key); return item[0] if item else None
@dataclass
class Replica:
    name: str
    data: dict = field(default_factory=dict)
    pending: list = field(default_factory=list)
    applied_version: int = 0
    def apply(self,key,value,version):
        self.data[key]=(value,version); self.applied_version=max(self.applied_version,version)
    def catch_up(self,steps=None):
        n=len(self.pending) if steps is None else min(steps,len(self.pending))
        for _ in range(n):
            k,v,ver=self.pending.pop(0); self.apply(k,v,ver)
        return self.applied_version
    def read(self,key):
        item=self.data.get(key); return item[0] if item else None
    def lag(self,primary): return primary.version-self.applied_version
def read_after_write(primary,replica,key,min_version):
    if replica.applied_version>=min_version:
        return {"value":replica.read(key),"served_by":replica.name}
    return {"value":primary.read(key),"served_by":"primary (replica lagging)"}
def range_shard(key,boundaries):
    for bound,shard in boundaries:
        if key<bound: return shard
    return boundaries[-1][1]
def hash_shard(key,num_shards):
    if num_shards<=0: raise ReplicaError("num_shards must be positive")
    return int(hashlib.sha256(str(key).encode()).hexdigest(),16)%num_shards
def shard_distribution(keys,shard_fn):
    return dict(Counter(shard_fn(k) for k in keys))
def hot_shards(distribution,factor=2.0):
    if not distribution: return []
    avg=sum(distribution.values())/len(distribution)
    return [s for s,c in distribution.items() if c>factor*avg]
