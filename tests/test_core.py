import pytest
from replication_sharding.core import (
    Primary,
    Replica,
    ReplicaError,
    hash_shard,
    hot_shards,
    range_shard,
    read_after_write,
    shard_distribution,
)


def setup_pr():
    p=Primary(); r=Replica("replica-1"); p.replicas=[r]; return p,r
def test_async_stale_until_catchup():
    p,r=setup_pr(); p.write("seat:B12","sold",mode="async")
    assert r.read("seat:B12") is None; r.catch_up(); assert r.read("seat:B12")=="sold"
def test_sync_immediate():
    p,r=setup_pr(); p.write("seat:B12","sold",mode="sync"); assert r.read("seat:B12")=="sold"
def test_lag_counts():
    p,r=setup_pr(); p.write("a",1); p.write("b",2); assert r.lag(p)==2
    r.catch_up(1); assert r.lag(p)==1
def test_raw_uses_primary_when_lagging():
    p,r=setup_pr(); v=p.write("seat:B12","sold:fan-9")
    out=read_after_write(p,r,"seat:B12",v)
    assert out["value"]=="sold:fan-9" and "primary" in out["served_by"]
def test_raw_uses_replica_when_caught_up():
    p,r=setup_pr(); v=p.write("seat:B12","sold",mode="sync")
    assert read_after_write(p,r,"seat:B12",v)["served_by"]=="replica-1"
def test_bad_mode_rejected():
    p,_r=setup_pr()
    with pytest.raises(ReplicaError): p.write("a",1,mode="eventually-maybe")
def test_range_shard():
    bounds=[("evt-100","A"),("evt-200","B"),("~","C")]
    assert range_shard("evt-050",bounds)=="A" and range_shard("evt-150",bounds)=="B"
def test_hash_shard_stable_bounded():
    assert hash_shard("user-7",4)==hash_shard("user-7",4)
    assert all(0<=hash_shard(f"u{i}",4)<4 for i in range(50))
def test_hash_distribution_even():
    dist=shard_distribution([f"user-{i}" for i in range(1000)],lambda k:hash_shard(k,4))
    assert hot_shards(dist)==[]
def test_hot_shard_detected():
    assert hot_shards({"A":900,"B":50,"C":50})==["A"]
def test_hash_shard_bad_count():
    with pytest.raises(ReplicaError): hash_shard("x",0)
