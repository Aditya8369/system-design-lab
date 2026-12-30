"""Run the distributed cache: lose a node, race a slow reader, and soak up a hot key."""

from __future__ import annotations

import random
import sys
from pathlib import Path

from distributed_cache import DistributedCache, VersionedDatabase

# Import chapter 20 directly so stampede simulation reuses its exact implementation.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "20-caching-strategies"))
from caching import simulate_hot_key  # noqa: E402

SEED = 42
NODES = [f"cache-{i}" for i in range(1, 7)]
CAPACITY_PER_NODE = 500
NUM_KEYS = 600
READS = 6000
TTL_S = 60.0
DEAD_NODES = 1
RACE_RUNS = 200
HOT_KEY = "profile:celebrity"
HOT_SHARE = 0.45
HOT_READS = 10000
HOT_REPLICAS = 6


def _failover_run(copies: int, dead_count: int) -> tuple[float, int, int]:
    now = 0.0
    rng = random.Random(SEED)
    cache = DistributedCache(NODES, CAPACITY_PER_NODE, copies=copies, clock=lambda: now, rng=rng)
    keys = [f"item:{i}" for i in range(NUM_KEYS)]
    for key in keys:
        cache.set(key, f"val-{key}", ttl=TTL_S)
    for name in NODES[:dead_count]:
        cache.kill_node(name)
    for _ in range(READS):
        cache.get(rng.choice(keys))
    # Advance past TTL to verify expired entries count as misses, not stale hits.
    now = TTL_S + 1.0
    expired_hits = sum(1 for key in keys[:50] if cache.get(key) is not None)
    # Report hit rate from the live-node phase (before TTL expired).
    live_hits = cache.hits - expired_hits
    live_rate = (live_hits / READS) * 100
    return live_rate, cache.failovers, expired_hits


def _single_stale_race(protect_stale: bool) -> tuple[bool, str | None, int]:
    """One slow reader misses, reads v1, pauses while writer updates to v2 and deletes."""
    now = 0.0
    db = VersionedDatabase()
    db.write("price:book", "100")  # version 1
    cache = DistributedCache(
        NODES, CAPACITY_PER_NODE, copies=2, clock=lambda: now, protect_stale=protect_stale
    )
    # Slow reader misses cache and reads the DB at version 1.
    assert cache.get("price:book") is None
    stale_val, stale_ver = db.read("price:book")
    assert stale_val is not None
    # Writer updates DB to version 2 and invalidates the cache.
    new_ver = db.write("price:book", "200")
    cache.delete("price:book", version=new_ver)
    # Slow reader finally wakes up and tries to fill the cache with version 1.
    cache.set("price:book", stale_val, ttl=TTL_S, version=stale_ver)
    # Next reader asks the cache; on a miss it loads the truth from the DB.
    seen = cache.get("price:book")
    if seen is None:
        fresh_val, fresh_ver = db.read("price:book")
        assert fresh_val is not None
        cache.set("price:book", fresh_val, ttl=TTL_S, version=fresh_ver)
        seen = fresh_val
    return seen != "200", seen, cache.stale_rejected


def _stale_race_batch(protect_stale: bool) -> tuple[int, int]:
    rng = random.Random(SEED)
    stale_reads = 0
    rejected = 0
    for i in range(RACE_RUNS):
        now = 0.0
        db = VersionedDatabase()
        key = f"order:{i}"
        old_val = f"old-{rng.randint(10, 99)}"
        new_val = f"new-{rng.randint(100, 999)}"
        db.write(key, old_val)
        cache = DistributedCache(
            NODES, CAPACITY_PER_NODE, copies=2, clock=lambda: now, protect_stale=protect_stale
        )
        # Seed cache on some runs, leave cold on others to mix eviction and cold-miss races.
        if rng.random() < 0.5:
            cache.set(key, old_val, ttl=TTL_S, version=1)
            cache.delete(key, version=1)
        read_val, read_ver = db.read(key)
        assert read_val is not None
        write_ver = db.write(key, new_val)
        cache.delete(key, version=write_ver)
        # Occasionally advance time slightly, still within tombstone_ttl.
        now += rng.uniform(0.0, 5.0)
        cache.set(key, read_val, ttl=TTL_S, version=read_ver)
        observed = cache.get(key)
        if observed is None:
            observed, _ = db.read(key)
        if observed != new_val:
            stale_reads += 1
        rejected += cache.stale_rejected
    return stale_reads, rejected


def _hot_key_run(spread_hot: bool) -> tuple[str, int, float, int]:
    rng = random.Random(SEED)
    cache = DistributedCache(NODES, CAPACITY_PER_NODE, copies=2, rng=rng)
    if spread_hot:
        cache.mark_hot(HOT_KEY, copies=HOT_REPLICAS)
    keys = [f"user:{i}" for i in range(200)]
    for key in keys:
        cache.set(key, f"data-{key}", ttl=TTL_S)
    cache.set(HOT_KEY, "celeb-profile", ttl=TTL_S)
    # Reset request counters so only read traffic is measured.
    for node in cache.nodes.values():
        node.requests = 0
    for _ in range(HOT_READS):
        if rng.random() < HOT_SHARE:
            cache.get(HOT_KEY)
        else:
            cache.get(rng.choice(keys))
    name, load = cache.busiest_node()
    fair_share = HOT_READS / len(NODES)
    return name, load, load / fair_share, sum(cache.loads_per_node().values())


def _stampede_summary() -> dict[str, tuple[int, int]]:
    rng = random.Random(SEED)
    # 200 req/s arriving over 2 s; hot key expires at t=1.0 s and takes 0.2 s to reload.
    arrivals = [rng.uniform(0.0, 2.0) for _ in range(400)]
    out: dict[str, tuple[int, int]] = {}
    for mode in ("naive", "single-flight", "xfetch"):
        result = simulate_hot_key(
            arrivals, expiry=1.0, recompute=0.2, mode=mode, rng=random.Random(SEED)
        )
        out[mode] = (result.db_loads, result.waited)
    return out


def main() -> None:
    print(f"SIMULATION: distributed cache on {len(NODES)} nodes (chapters 02, 03 and 20)\n")

    print(f"[1/4] {DEAD_NODES} node(s) die after warming {NUM_KEYS} keys "
          f"({READS} reads, TTL {TTL_S:.0f} s)")
    one_rate, _, one_exp = _failover_run(copies=1, dead_count=DEAD_NODES)
    two_rate, two_failovers, two_exp = _failover_run(copies=2, dead_count=DEAD_NODES)
    print("      replication     hit rate   failover reads   hits after TTL")
    print(f"      1 copy            {one_rate:5.1f}%                0                {one_exp}")
    print(f"      2 copies          {two_rate:5.1f}%             "
          f"{two_failovers:4d}                {two_exp}\n")

    print(f"[2/4] Stale value race: slow reader writes v1 after update+delete ({RACE_RUNS} runs)")
    _, bad_seen, _ = _single_stale_race(protect_stale=False)
    _, good_seen, good_rej = _single_stale_race(protect_stale=True)
    bad_stale, _ = _stale_race_batch(protect_stale=False)
    good_stale, total_rej = _stale_race_batch(protect_stale=True)
    print(f"      one trace without fix: next reader sees {bad_seen!r} (expected '200')")
    print(f"      one trace with fix:    next reader sees {good_seen!r} "
          f"({good_rej} replica writes blocked)")
    print(f"      {RACE_RUNS} races without fix:   {bad_stale:3d} stale reads")
    print(f"      {RACE_RUNS} races with fix:      {good_stale:3d} stale reads "
          f"({total_rej} replica writes blocked)\n")

    print(f"[3/4] Hot key gets {HOT_SHARE * 100:.0f}% of {HOT_READS} reads "
          f"(fair share: {HOT_READS / len(NODES):.0f} reads/node)")
    b_name, b_load, b_ratio, _ = _hot_key_run(spread_hot=False)
    a_name, a_load, a_ratio, _ = _hot_key_run(spread_hot=True)
    hot_label = f"hot key on {HOT_REPLICAS} node(s)"
    print("      strategy                      busiest node   reads   vs fair share")
    print(f"      normal (2 copies, primary)    {b_name:<12s}    {b_load:4d}         "
          f"{b_ratio:.2f}x")
    print(f"      {hot_label:<29s} {a_name:<12s}    {a_load:4d}         "
          f"{a_ratio:.2f}x\n")

    print("[4/4] When a hot key's TTL expires (chapter 20 simulate_hot_key)")
    stampede = _stampede_summary()
    print("      defence          db loads   requests waited")
    for mode in ("naive", "single-flight", "xfetch"):
        loads, waited = stampede[mode]
        print(f"      {mode:<15s}      {loads:2d}                {waited:2d}")

    print(
        f"\nRESULT: with {DEAD_NODES} node(s) down, 2 copies kept the hit rate at "
        f"{two_rate:.1f}% vs {one_rate:.1f}% with 1 copy.\n"
        f"        Versioned tombstones cut stale reads from {bad_stale} to {good_stale} in "
        f"{RACE_RUNS} races, and spreading the hot key\n"
        f"        across {HOT_REPLICAS} node(s) cut the busiest node's load from "
        f"{b_load} to {a_load} reads."
    )


if __name__ == "__main__":
    main()
