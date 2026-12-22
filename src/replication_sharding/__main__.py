from .core import (
    Primary,
    Replica,
    hash_shard,
    hot_shards,
    range_shard,
    read_after_write,
    shard_distribution,
)


def main():
    p=Primary(); r=Replica("replica-1"); p.replicas=[r]
    v=p.write("seat:B12","sold:fan-9",mode="async")
    print("async write v",v,"replica read (stale):",r.read("seat:B12"),"lag:",r.lag(p))
    print("read-after-write guard:",read_after_write(p,r,"seat:B12",v))
    r.catch_up(); print("after catch-up replica read:",r.read("seat:B12"),"lag:",r.lag(p))
    p.write("seat:B13","sold:fan-2",mode="sync")
    print("sync write replica read immediately:",r.read("seat:B13"))
    bounds=[("evt-100","shard-A"),("evt-200","shard-B"),("~","shard-C")]
    print("range shard evt-150:",range_shard("evt-150",bounds))
    dist=shard_distribution([f"user-{i}" for i in range(1000)],lambda k: hash_shard(k,4))
    print("hash shard distribution (1000 users, 4 shards):",dist,"hot:",hot_shards(dist))
    skewed=shard_distribution(["evt-001"]*900+[f"evt-{i:03d}" for i in range(100)],
                              lambda k: range_shard(k,bounds))
    print("range distribution with one hot event:",skewed,"hot:",hot_shards(skewed))
if __name__=="__main__": main()
