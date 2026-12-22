# System Design Part 1 - Replication and Sharding (Concert Ticket App)

By Aventure Cloud

Primary/replica sync vs async replication lag and read-after-write, plus range vs hash sharding and hot-shard detection for NorthHarvest Tickets.

Fictional data only: NorthHarvest Tickets, seat B12, example domains/IPs.
Offline, standard-library-only Python. No API keys, no cloud resources,
nothing deployed. This is a teaching simulation, not production code.

Companion: System Design Part 2 covers related building blocks from a
general platform angle; this lab stays specific to the concert ticket app.

## Run

```bash
PYTHONPATH=src python3 -m replication_sharding   # demo
python3 eval_gate.py              # eval gate (bypass + reject cases)
python3 -m pytest -q              # 11 tests
```

## Demo output (real run)

```text
async write v 1 replica read (stale): None lag: 1
read-after-write guard: {'value': 'sold:fan-9', 'served_by': 'primary (replica lagging)'}
after catch-up replica read: sold:fan-9 lag: 0
sync write replica read immediately: sold:fan-2
range shard evt-150: shard-B
hash shard distribution (1000 users, 4 shards): {1: 243, 3: 243, 2: 259, 0: 255} hot: []
range distribution with one hot event: {'shard-A': 1000} hot: []
```

## Eval gate output (real run)

```text
PASS read-after-write never serves stale replica value (buyer sees own purchase)
PASS replica converges after catch-up
EVAL GATE: PASS
```

## Key ideas

- Async replication is fast but replicas lag; sync is consistent but couples availability.
- Read-after-write needs a version check or primary pinning.
- Range sharding keeps ranges together but a hot event overloads one shard.
- Hash sharding spreads keys evenly but range queries scatter.

## Honest limits

- Simulation only: in-memory state, no network, no database, no deployment.
- Numbers come from the deterministic demo/tests above, not benchmarks.
- 11 self-written regression tests covering the behaviours in
  `tests/test_core.py` and the reject cases in `eval_gate.py`.

## Layout

- `src/replication_sharding/core.py` - implementation
- `src/replication_sharding/__main__.py` - demo (`python -m replication_sharding`)
- `tests/test_core.py` - pytest suite
- `eval_gate.py` - gate script, exits non-zero on any failed check
- `knowledge/notes.md` - study notes
