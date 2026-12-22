# Notes - System Design Part 1 - Replication and Sharding (Concert Ticket App)

By Aventure Cloud

- Async replication is fast but replicas lag; sync is consistent but couples availability.
- Read-after-write needs a version check or primary pinning.
- Range sharding keeps ranges together but a hot event overloads one shard.
- Hash sharding spreads keys evenly but range queries scatter.
