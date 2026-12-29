# Design 10 · Distributed Cache

A single cache server runs out of memory and dies loudly. Spreading keys across a cluster fixes capacity, but creates four new problems: entries stay stale unless they expire, losing a node drops every key it owned, a slow reader can put an old value back right after a delete, and one celebrity key can overwhelm its machine. This design runs all four problems on a six-node cluster and shows the fix for each one.

It's the runnable companion to the [distributed cache mock interview](../../interviews/03-distributed-cache.md). Read that for the full 45-minute answer (capacity estimates, gossip membership, Merkle-tree repair). Run this to watch TTLs, replicas, tombstones, hot keys and stampedes work together.

## The design

![Distributed cache architecture and measured results. Clients route keys through HashRing.nodes_for (chapter 03) to two distinct LRUCache nodes (chapter 02) with TTL expiry and versioned tombstones, backed by a versioned Database (chapter 20). When cache-1 dies, reads fail over to cache-2. During a stale value race, a delete writes a version-2 tombstone that blocks a slow reader carrying version 1. Measured results: with 1 dead node, hit rate is 82.9% with 1 copy and 100.0% with 2 copies; across 200 stale races, stale reads drop from 200 to 0; for a hot key taking 45% of reads, the busiest node drops from 5,278 reads (3.17x fair share) to 1,829 reads (1.10x).](../../assets/designs/10-distributed-cache.svg)

[Design 01](../01-url-shortener/) already routes a cache with a hash ring, one copy per key. This design focuses on what happens after routing:

- **Two distinct copies:** `HashRing.nodes_for(key, 2)` picks two different servers, skipping consecutive virtual nodes that belong to the same machine. `get` reads the primary and fails over to the second copy when a node is dead.
- **TTL expiry:** `set(key, value, ttl)` stores an expiry timestamp alongside each value. Reads past `expires_at` count as misses and clear the entry lazily so stale data is never served.
- **Stale-write protection:** `delete(key, version=...)` leaves a short-lived tombstone with the new version. If a slow reader arrives later carrying an older version, the fill is rejected.
- **Hot-key spreading:** `mark_hot(key, copies)` replicates a hot key across more distinct nodes from the ring and spreads reads across them. `set` and `delete` still touch every copy.
- **Stampede protection:** when a hot entry's TTL expires, chapter 20's `simulate_hot_key` compares naive reloads, single-flight and XFetch.

### The tricky part: the stale value race

Cache-aside normally deletes on write:

1. A slow reader misses the cache and reads `'100'` (version 1) from the database.
2. A writer updates the database to `'200'` (version 2) and calls `delete(key)`.
3. The slow reader finally wakes up and writes `'100'` back into the cache.

Without a version check, every later reader hits `'100'` until the TTL expires. With versioned tombstones:

- `delete(key, version=2)` stores a tombstone `{version: 2, expires_at: now + tombstone_ttl}` outside the LRU so eviction cannot erase it before the slow reader finishes.
- `delete` also overwrites the live LRU entry with a sentinel so expiring the tombstone later cannot resurrect `'100'`.
- When the slow reader calls `set(key, '100', ttl, version=1)`, `1 < 2`, so every replica rejects it. The next reader misses, fetches `'200'` (version 2), clears the tombstone and caches `'200'`.

## Built from three chapters

Nothing here is re-implemented. Each part is imported, unchanged, from the chapter that teaches it:

| Part | Chapter | Its job in this design |
|---|---|---|
| Per-node storage and eviction | [02](../../02-lru-cache/) | Each cache server wraps an `LRUCache` |
| Replica placement | [03](../../03-consistent-hashing/) | `HashRing.nodes_for` picks distinct nodes for replicas and hot keys |
| Backing store and stampedes | [20](../../20-caching-strategies/) | `Database` counts reads and writes; `simulate_hot_key` models TTL-expiry stampedes |

## The code

One file holds the whole cluster:

- [distributed_cache.py](distributed_cache.py), 326 lines.
  - [`VersionedDatabase`](distributed_cache.py#L67-L96) wraps chapter 20's `Database` with a monotonic version counter per key.
  - [`CacheNode`](distributed_cache.py#L99-L208) adds TTL expiry and versioned tombstones on top of chapter 02's `LRUCache`.
    - [`CacheNode.get`](distributed_cache.py#L143-L156) treats expired entries and tombstoned versions as misses.
    - [`CacheNode.set`](distributed_cache.py#L158-L183) rejects writes older than an active tombstone or live entry when `protect_stale` is enabled.
    - [`CacheNode.delete`](distributed_cache.py#L185-L203) writes the tombstone outside the LRU and overwrites an existing entry with `_DELETED` so it cannot return when the tombstone expires.
  - [`DistributedCache`](distributed_cache.py#L211-L326) exposes `get`, `set(key, value, ttl)`, `delete`, `kill_node`, `revive_node` and `mark_hot`.
    - [`DistributedCache.get`](distributed_cache.py#L276-L295) walks the replica list returned by `HashRing.nodes_for` and fails over when a node is dead.
    - [`DistributedCache.mark_hot`](distributed_cache.py#L258-L263) widens a hot key's replica count so reads spread across more distinct nodes.

## Run it

```bash
python demo.py
python -m unittest
```

The demo is a deterministic simulation (fixed seed `42`): nodes are objects, time is a number moved forward by the script, and crashes flip `node.alive = False`. Real output:

![Animated recording of python demo.py](../../assets/demos/designs/10-distributed-cache.svg)

The same output as text:

<!-- demo-output:start -->
```text
SIMULATION: distributed cache on 6 nodes (chapters 02, 03 and 20)

[1/4] 1 node(s) die after warming 600 keys (6000 reads, TTL 60 s)
      replication     hit rate   failover reads   hits after TTL
      1 copy             82.9%                0                0
      2 copies          100.0%             1035                0

[2/4] Stale value race: slow reader writes v1 after update+delete (200 runs)
      one trace without fix: next reader sees '100' (expected '200')
      one trace with fix:    next reader sees '200' (2 replica writes blocked)
      200 races without fix:   200 stale reads
      200 races with fix:        0 stale reads (400 replica writes blocked)

[3/4] Hot key gets 45% of 10000 reads (fair share: 1667 reads/node)
      strategy                      busiest node   reads   vs fair share
      normal (2 copies, primary)    cache-3         5278         3.17x
      hot key on 6 node(s)          cache-2         1829         1.10x

[4/4] When a hot key's TTL expires (chapter 20 simulate_hot_key)
      defence          db loads   requests waited
      naive                40                40
      single-flight         1                40
      xfetch                1                 1

RESULT: with 1 node(s) down, 2 copies kept the hit rate at 100.0% vs 82.9% with 1 copy.
        Versioned tombstones cut stale reads from 200 to 0 in 200 races, and spreading the hot key
        across 6 node(s) cut the busiest node's load from 5278 to 1829 reads.
```
<!-- demo-output:end -->

What to notice:

- **Part 1:** when one of six nodes dies, single-copy caching loses roughly a sixth of its keys (`82.9%` hit rate). Two copies keep the hit rate at `100.0%` by serving `1035` reads from the surviving replica. After time moves past the 60 s TTL, expired entries return `0` hits.
- **Part 2:** without version checks, every single one of the `200` interleaved races caches the old value. With versioned tombstones, all `400` stale replica writes (`2` replicas × `200` races) are rejected and `0` stale reads occur.
- **Part 3:** consistent hashing balances *key counts*, not *traffic*. One key getting `45%` of reads pushes `cache-3` to `3.17x` its fair share (`5278` reads). Replicating that key to all six nodes drops the busiest node (`cache-2`) to `1829` reads (`1.10x`).
- **Part 4:** once a popular key's TTL expires, chapter 20's `simulate_hot_key` shows `40` requests hitting the database at once without protection, `1` load with `40` waiters under single-flight, and `1` load with `1` waiter under XFetch.

## Predict, then run

Change one line in [demo.py](demo.py), write down what you expect, then run it. Each answer quotes the real output, and CI re-runs every experiment, so the answers can't go stale.

1. **`DEAD_NODES = 2`**: two of the six nodes die. How well do two copies hold up?
   <details><summary>Answer</summary>

   <!-- predict: DEAD_NODES = 1 => DEAD_NODES = 2 -->
   ```text
   1 copy             65.1%                0                0
   2 copies           95.5%             1839                0
   ```
   Single-copy caching loses about a third of its reads (`65.1%`). Two copies still serve `95.5%` because a key is only lost when *both* of its chosen replicas die together.
   </details>

2. **`HOT_REPLICAS = 2`**: spread the hot key across 2 nodes instead of all 6. What happens to the busiest node?
   <details><summary>Answer</summary>

   <!-- predict: HOT_REPLICAS = 6 => HOT_REPLICAS = 2 -->
   ```text
   normal (2 copies, primary)    cache-3         5278         3.17x
   hot key on 2 node(s)          cache-3         3046         1.83x
   ```
   Reads split between the two replicas instead of piling onto the primary, cutting `cache-3` from `3.17x` to `1.83x` fair share. Spreading across all 6 nodes is still much flatter (`1.10x`).
   </details>

3. **`HOT_SHARE = 0.10`**: traffic is less skewed. Does hot-key replication still matter?
   <details><summary>Answer</summary>

   <!-- predict: HOT_SHARE = 0.45 => HOT_SHARE = 0.10 -->
   ```text
   normal (2 copies, primary)    cache-3         2327         1.40x
   hot key on 6 node(s)          cache-2         1843         1.11x
   ```
   Much less: the primary only reaches `1.40x` fair share instead of `3.17x`, so the extra replication writes buy a smaller win.
   </details>

## Trade-offs

| Choice | Gain | Cost |
|---|---|---|
| **2 copies vs 1 copy** | Survives 1 node crash with 100.0% hit rate | 2× memory and 2× write/delete traffic |
| **Versioned tombstones** | Blocks stale fills after a delete, even past LRU eviction | Extra metadata per deleted key until `tombstone_ttl` expires, plus a version source |
| **Replicating hot keys** | Drops busiest node from 3.17x to 1.10x fair share | Every update or delete must touch all hot replicas |
| **Revived node starts empty** | Cannot resurrect pre-crash stale values | Cold cache until warmed again |

## How it's done in production

- **Memcached** expires items lazily on read and reclaims memory with LRU eviction. Its `gets`/`cas` protocol gives clients a version token to avoid overwriting newer data.
- **Meta's Memcache** (Nishtala et al., NSDI 2013) uses **leases**: a token handed out on a cache miss and invalidated by a concurrent `delete`, stopping both stale sets from slow readers and thundering herds.
- **Redis** combines lazy expiration on access with periodic active sampling so unaccessed expired keys still get freed over time.
- **XFetch** (Vattani et al., VLDB 2015) refreshes popular entries probabilistically before TTL expiry so readers rarely wait on a recompute.

## What this design leaves out

- **Automatic hot-key detection.** Callers invoke `mark_hot` explicitly. Production systems detect skew dynamically, for example with a Count-Min Sketch ([chapter 29](../../29-count-min-sketch/)).
- **Membership and failure detection.** Clients are told directly when a node dies (`kill_node`). Real clusters learn this via gossip ([chapter 15](../../15-gossip-protocol/)) or a config service ([design 09](../09-coordination-service/)).
- **Replica repair after partial outages.** A node that comes back starts empty; syncing replicas without scanning every key uses Merkle trees ([chapter 17](../../17-merkle-trees/)).
- **Bounded tombstone memory.** In this simulation, tombstones expire lazily on access; a production node sweeps expired tombstones periodically or caps the map.
- **Real concurrency and clock skew.** Versioned tombstones assume the slow reader finishes within `tombstone_ttl` and the database supplies monotonic versions.

## Go further

- [Scaling Memcache at Facebook](https://www.usenix.org/system/files/conference/nsdi13/nsdi13-final170_update.pdf), Nishtala et al., NSDI 2013: leases for stale sets and thundering herds.
- [Memcached protocol documentation](https://github.com/memcached/memcached/blob/master/doc/protocol.txt): `gets`, `cas` and expiration behavior.
- [Redis `EXPIRE` documentation](https://redis.io/docs/latest/commands/expire/): passive and active key expiration.
- [Optimal Probabilistic Cache Stampede Prevention](https://www.vldb.org/pvldb/vol8/p886-vattani.pdf), Vattani et al., VLDB 2015: the XFetch algorithm used in part 4.
- [Chapter 02](../../02-lru-cache/), [chapter 03](../../03-consistent-hashing/) and [chapter 20](../../20-caching-strategies/): the three building blocks this design imports.
