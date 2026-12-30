"""Unit tests for the distributed cache design."""

from __future__ import annotations

import random
import unittest

from distributed_cache import CacheNode, DistributedCache, VersionedDatabase


class FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class DistributedCacheTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.nodes = [f"n{i}" for i in range(1, 6)]

    def test_validation_rejects_bad_inputs(self) -> None:
        with self.assertRaises(ValueError):
            DistributedCache([], capacity_per_node=10)
        with self.assertRaises(ValueError):
            DistributedCache(["a", "a"], capacity_per_node=10)
        with self.assertRaises(ValueError):
            DistributedCache(["a", "b"], capacity_per_node=10, copies=3)
        with self.assertRaises(ValueError):
            DistributedCache(["a", "b"], 10, copies=True)  # type: ignore[arg-type]
        cache = DistributedCache(self.nodes, capacity_per_node=10, clock=self.clock)
        for bad_ttl in (0, -5, float("nan"), float("inf"), True):
            with self.subTest(ttl=bad_ttl), self.assertRaises(ValueError):
                cache.set("k", "v", ttl=bad_ttl)  # type: ignore[arg-type]
        cache.kill_node("n1")
        with self.assertRaises(ValueError):
            DistributedCache(["n1"], capacity_per_node=10, clock=self.clock).set("k", "v", ttl=0)
        for name in self.nodes:
            cache.kill_node(name)
        with self.assertRaises(ValueError):
            cache.set("k", "v", ttl=-1)

    def test_set_get_delete_and_ttl_expiry(self) -> None:
        cache = DistributedCache(self.nodes, capacity_per_node=10, copies=2, clock=self.clock)
        self.assertIsNone(cache.get("missing"))
        self.assertTrue(cache.set("user:1", "alice", ttl=5.0))
        self.assertEqual(cache.get("user:1"), "alice")
        self.clock.advance(4.9)
        self.assertEqual(cache.get("user:1"), "alice")
        self.clock.advance(0.1)
        self.assertIsNone(cache.get("user:1"))
        # Re-setting after expiry succeeds cleanly.
        self.assertTrue(cache.set("user:1", "alice-2", ttl=5.0))
        self.assertEqual(cache.get("user:1"), "alice-2")
        cache.delete("user:1")
        self.assertIsNone(cache.get("user:1"))

    def test_two_copies_live_on_distinct_nodes_and_survive_one_crash(self) -> None:
        cache = DistributedCache(self.nodes, capacity_per_node=100, copies=2, clock=self.clock)
        keys = [f"k{i}" for i in range(50)]
        for key in keys:
            owners = cache.ring.nodes_for(key, 2)
            self.assertEqual(len(set(owners)), 2)
            cache.set(key, f"v-{key}", ttl=60.0)
        cache.kill_node(self.nodes[0])
        hits = sum(1 for key in keys if cache.get(key) == f"v-{key}")
        self.assertEqual(hits, len(keys))
        self.assertGreater(cache.failovers, 0)

    def test_one_copy_loses_keys_on_dead_node(self) -> None:
        cache = DistributedCache(self.nodes, capacity_per_node=100, copies=1, clock=self.clock)
        keys = [f"k{i}" for i in range(100)]
        for key in keys:
            cache.set(key, f"v-{key}", ttl=60.0)
        dead = self.nodes[0]
        expected_lost = sum(1 for key in keys if cache.ring.nodes_for(key, 1)[0] == dead)
        self.assertGreater(expected_lost, 0)
        cache.kill_node(dead)
        misses = sum(1 for key in keys if cache.get(key) is None)
        self.assertEqual(misses, expected_lost)

    def test_revived_node_starts_empty(self) -> None:
        cache = DistributedCache(self.nodes, capacity_per_node=10, copies=2, clock=self.clock)
        owners = cache.ring.nodes_for("session:1", 2)
        cache.set("session:1", "old", ttl=60.0)
        cache.kill_node(owners[0])
        cache.delete("session:1")
        cache.revive_node(owners[0])
        self.assertIsNone(cache.nodes[owners[0]].get("session:1"))
        self.assertIsNone(cache.get("session:1"))

    def test_stale_value_race_reproduced_and_prevented(self) -> None:
        for protect, expect_accepted, expect_value in (
            (False, True, "100"),
            (True, False, None),
        ):
            with self.subTest(protect_stale=protect):
                db = VersionedDatabase()
                db.write("price", "100")  # v1
                cache = DistributedCache(
                    self.nodes,
                    capacity_per_node=10,
                    copies=2,
                    clock=self.clock,
                    protect_stale=protect,
                )
                self.assertIsNone(cache.get("price"))
                old_val, old_ver = db.read("price")
                assert old_val is not None
                new_ver = db.write("price", "200")  # v2
                cache.delete("price", version=new_ver)
                accepted = cache.set("price", old_val, ttl=60.0, version=old_ver)
                self.assertEqual(accepted, expect_accepted)
                self.assertEqual(cache.get("price"), expect_value)
                if protect:
                    self.assertEqual(cache.stale_rejected, 2)
                    # A fresh read with version 2 is accepted and clears the tombstone.
                    self.assertTrue(cache.set("price", "200", ttl=60.0, version=new_ver))
                    self.assertEqual(cache.get("price"), "200")

    def test_tombstone_survives_lru_eviction(self) -> None:
        node = CacheNode("n1", capacity=2, clock=self.clock, protect_stale=True, tombstone_ttl=10.0)
        node.set("target", "v1", ttl=60.0, version=1)
        node.delete("target", version=2)
        # Fill the LRU past capacity so "target" is evicted from chapter 02's LRUCache.
        node.set("other1", "a", ttl=60.0, version=1)
        node.set("other2", "b", ttl=60.0, version=1)
        self.assertNotIn("target", node.lru)
        # Slow reader carrying v1 must still be blocked by the tombstone.
        self.assertFalse(node.set("target", "v1", ttl=60.0, version=1))
        self.assertIsNone(node.get("target"))
        # Once the tombstone expires, a later write is accepted again.
        self.clock.advance(11.0)
        self.assertTrue(node.set("target", "v1-late", ttl=60.0, version=1))

    def test_tombstone_expiry_does_not_resurrect_old_entry(self) -> None:
        node = CacheNode("n1", capacity=2, clock=self.clock, protect_stale=True, tombstone_ttl=5.0)
        node.set("k", "old", ttl=60.0, version=1)
        node.delete("k", version=2)
        self.clock.advance(6.0)
        self.assertIsNone(node.get("k"))

    def test_standalone_delete_blocks_older_version_fill(self) -> None:
        cache = DistributedCache(self.nodes, capacity_per_node=10, copies=2, clock=self.clock)
        cache.set("doc", "v1", ttl=60.0, version=1)
        cache.delete("doc")  # bumps tombstone version to 2
        self.assertFalse(cache.set("doc", "v1", ttl=60.0, version=1))
        self.assertIsNone(cache.get("doc"))
        # A plain direct write (version=None) always advances past the tombstone.
        self.assertTrue(cache.set("doc", "fresh", ttl=60.0))
        self.assertEqual(cache.get("doc"), "fresh")

    def test_delete_unknown_key_does_not_evict_live_key(self) -> None:
        node = CacheNode("n1", capacity=1, clock=self.clock)
        node.set("keep", "yes", ttl=60.0)
        node.delete("unknown")
        self.assertEqual(node.get("keep"), "yes")

    def test_newer_live_entry_blocks_older_version_overwrite(self) -> None:
        node = CacheNode("n1", capacity=5, clock=self.clock, protect_stale=True)
        self.assertTrue(node.set("k", "v2", ttl=60.0, version=2))
        self.assertFalse(node.set("k", "v1", ttl=60.0, version=1))
        self.assertEqual(node.get("k"), "v2")
        # Same version refreshes TTL cleanly.
        self.assertTrue(node.set("k", "v2-refresh", ttl=60.0, version=2))
        self.assertEqual(node.get("k"), "v2-refresh")

    def test_hot_key_spreading_reduces_busiest_node_and_deletes_all_copies(self) -> None:
        rng = random.Random(7)
        cold = DistributedCache(self.nodes, capacity_per_node=50, copies=2, rng=rng)
        cold.set("hot", "star", ttl=60.0)
        for node in cold.nodes.values():
            node.requests = 0
        for _ in range(1000):
            cold.get("hot")
        _, cold_max = cold.busiest_node()

        warm = DistributedCache(
            self.nodes, capacity_per_node=50, copies=2, rng=random.Random(7)
        )
        warm.mark_hot("hot", copies=len(self.nodes))
        warm.set("hot", "star", ttl=60.0)
        for node in warm.nodes.values():
            node.requests = 0
        for _ in range(1000):
            warm.get("hot")
        _, warm_max = warm.busiest_node()

        self.assertEqual(cold_max, 1000)
        self.assertLess(warm_max, 260)
        warm.delete("hot")
        for name in self.nodes:
            self.assertIsNone(warm.nodes[name].get("hot"))


if __name__ == "__main__":
    unittest.main()
