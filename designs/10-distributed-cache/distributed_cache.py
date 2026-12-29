"""Distributed in-memory cache with TTLs, replication, stale-write protection, and hot keys.

SIMULATION: cache nodes are objects, the database is chapter 20's in-memory dict, and time is
a number the caller moves forward. Every building block is imported, unchanged, from the
chapter that teaches it:
    - LRUCache (chapter 02): per-node storage and O(1) eviction.
    - HashRing.nodes_for (chapter 03): deterministic placement of distinct replicas.
    - Database (chapter 20): tracks reads and writes behind the cache.

Terms used below:
    TTL        - time to live: seconds before a cached entry expires and counts as a miss.
    replica    - an extra copy of a key stored on a different node so a crash stays a hit.
    tombstone  - a short-lived marker left by `delete` that carries the new version, so a slow
                 reader that saw an older version cannot write stale data back into the cache.
    hot key    - one key receiving a large share of traffic, overloading its primary node.
"""

from __future__ import annotations

import math
import random
import sys
from pathlib import Path
from typing import Callable, NamedTuple

# Import the chapters, never copy them. parents[2] is the repo root.
REPO = Path(__file__).resolve().parents[2]
for chapter in ("02-lru-cache", "03-consistent-hashing", "20-caching-strategies"):
    sys.path.insert(0, str(REPO / chapter))
from caching import Database  # noqa: E402
from consistent_hashing import HashRing  # noqa: E402
from lru_cache import LRUCache  # noqa: E402

Clock = Callable[[], float]


def _check_positive_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a whole number >= 1, got {value!r}")
    return value


def _check_positive_float(value: object, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number > 0, got {value!r}")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite number > 0, got {value!r}")
    return float(value)


class _Entry(NamedTuple):
    value: str
    expires_at: float
    version: int


class _Tombstone(NamedTuple):
    version: int
    expires_at: float


# Chapter 02's LRUCache has no delete(). Writing this sentinel replaces a deleted or expired
# value so it cannot reappear later if a tombstone expires while the key is still in the LRU.
_DELETED = object()


class VersionedDatabase:
    """Wraps chapter 20's Database with a monotonic version per key."""

    def __init__(self) -> None:
        self.db = Database()
        self._versions: dict[str, int] = {}

    @property
    def reads(self) -> int:
        return self.db.reads

    @property
    def writes(self) -> int:
        return self.db.writes

    def read(self, key: str) -> tuple[str | None, int]:
        return self.db.read(key), self._versions.get(key, 0)

    def write(self, key: str, value: str) -> int:
        self.db.write(key, value)
        version = self._versions.get(key, 0) + 1
        self._versions[key] = version
        return version

    def delete(self, key: str) -> int:
        self.db.writes += 1
        self.db.data.pop(key, None)
        version = self._versions.get(key, 0) + 1
        self._versions[key] = version
        return version


class CacheNode:
    """One cache server: chapter 02's LRUCache plus TTL expiry and versioned tombstones."""

    def __init__(
        self,
        name: str,
        capacity: int,
        clock: Clock,
        protect_stale: bool = True,
        tombstone_ttl: float = 30.0,
    ) -> None:
        self.name = name
        self.capacity = _check_positive_int(capacity, "capacity")
        self._clock = clock
        self.protect_stale = protect_stale
        self.tombstone_ttl = _check_positive_float(tombstone_ttl, "tombstone_ttl")
        self.lru: LRUCache[str, object] = LRUCache(self.capacity)
        # Stored outside the LRU so a tombstone survives even if the key itself is evicted
        # before a slow reader arrives with an old value.
        self._tombstones: dict[str, _Tombstone] = {}
        self.alive = True
        self.requests = 0
        self.hits = 0
        self.misses = 0
        self.stale_rejected = 0

    def _active_tombstone(self, key: str, now: float) -> _Tombstone | None:
        tomb = self._tombstones.get(key)
        if tomb is None:
            return None
        if now >= tomb.expires_at:
            del self._tombstones[key]
            return None
        return tomb

    def _current_entry(self, key: str, now: float) -> _Entry | None:
        raw = self.lru.get(key)
        if not isinstance(raw, _Entry):
            return None
        if now >= raw.expires_at:
            self.lru.put(key, _DELETED)
            return None
        return raw

    def get(self, key: str) -> str | None:
        """Return the cached value if present, unexpired, and not deleted; else None."""
        self.requests += 1
        now = self._clock()
        tomb = self._active_tombstone(key, now)
        entry = self._current_entry(key, now)
        if entry is None:
            self.misses += 1
            return None
        if tomb is not None and entry.version < tomb.version:
            self.misses += 1
            return None
        self.hits += 1
        return entry.value

    def set(self, key: str, value: str, ttl: float, version: int | None = None) -> bool:
        """Store `key` for `ttl` seconds. Returns False if rejected as stale."""
        ttl_s = _check_positive_float(ttl, "ttl")
        self.requests += 1
        now = self._clock()
        tomb = self._active_tombstone(key, now)
        entry = self._current_entry(key, now) if key in self.lru else None

        if self.protect_stale and version is not None:
            if tomb is not None and version < tomb.version:
                self.stale_rejected += 1
                return False
            if entry is not None and version < entry.version:
                self.stale_rejected += 1
                return False

        if version is None:
            base = max(entry.version if entry else 0, tomb.version if tomb else 0)
            resolved_version = base + 1
        else:
            resolved_version = version

        if tomb is not None and resolved_version >= tomb.version:
            del self._tombstones[key]
        self.lru.put(key, _Entry(value, now + ttl_s, resolved_version))
        return True

    def delete(self, key: str, version: int | None = None) -> None:
        """Invalidate `key` and record a tombstone when stale protection is enabled."""
        self.requests += 1
        now = self._clock()
        tomb = self._active_tombstone(key, now)
        raw = self.lru.get(key) if key in self.lru else None
        entry = raw if isinstance(raw, _Entry) else None

        if self.protect_stale:
            if version is None:
                base = max(entry.version if entry else 0, tomb.version if tomb else 0)
                tomb_version = base + 1
            else:
                tomb_version = max(version, tomb.version if tomb else 0)
            self._tombstones[key] = _Tombstone(tomb_version, now + self.tombstone_ttl)

        # Only overwrite if present so deleting an unknown key never evicts a useful entry.
        if key in self.lru:
            self.lru.put(key, _DELETED)

    def wipe(self) -> None:
        """Restart the node with empty memory (what happens when a RAM cache crashes)."""
        self.lru = LRUCache(self.capacity)
        self._tombstones.clear()


class DistributedCache:
    """Cluster of CacheNodes routed with chapter 03's HashRing.nodes_for."""

    def __init__(
        self,
        nodes: list[str],
        capacity_per_node: int,
        copies: int = 2,
        vnodes_per_node: int = 100,
        clock: Clock | None = None,
        rng: random.Random | None = None,
        protect_stale: bool = True,
        tombstone_ttl: float = 30.0,
    ) -> None:
        if not nodes:
            raise ValueError("a distributed cache needs at least one node")
        if len(set(nodes)) != len(nodes):
            raise ValueError("node names must be unique")
        _check_positive_int(copies, "copies")
        if copies > len(nodes):
            raise ValueError(f"asked for {copies} copies but cluster has {len(nodes)} nodes")
        self.copies = copies
        self.protect_stale = protect_stale
        self._clock: Clock = clock if clock is not None else (lambda: 0.0)
        self._rng = rng if rng is not None else random.Random(0)
        self.ring = HashRing(vnodes_per_node=vnodes_per_node)
        self.nodes: dict[str, CacheNode] = {}
        for name in nodes:
            self.ring.add_node(name)
            self.nodes[name] = CacheNode(
                name, capacity_per_node, self._clock, protect_stale, tombstone_ttl
            )
        self._hot_copies: dict[str, int] = {}
        self.hits = 0
        self.misses = 0
        self.failovers = 0
        self.stale_rejected = 0

    @property
    def hit_rate(self) -> float:
        total = self.hits + self.misses
        return self.hits / total if total else 0.0

    def _owners_for(self, key: str) -> list[str]:
        count = self._hot_copies.get(key, self.copies)
        return self.ring.nodes_for(key, count)

    def mark_hot(self, key: str, copies: int | None = None) -> None:
        """Replicate a hot key across `copies` distinct nodes (default: every node)."""
        target = len(self.nodes) if copies is None else _check_positive_int(copies, "copies")
        if target > len(self.nodes):
            raise ValueError(f"asked for {target} copies but cluster has {len(self.nodes)} nodes")
        self._hot_copies[key] = target

    def unmark_hot(self, key: str) -> None:
        self._hot_copies.pop(key, None)

    def kill_node(self, name: str) -> None:
        self.nodes[name].alive = False

    def revive_node(self, name: str) -> None:
        node = self.nodes[name]
        node.wipe()
        node.alive = True

    def get(self, key: str) -> str | None:
        """Read from the primary replica, falling back to another copy if a node is dead."""
        owners = self._owners_for(key)
        if key in self._hot_copies:
            start = self._rng.randrange(len(owners))
            owners = owners[start:] + owners[:start]
        for idx, name in enumerate(owners):
            node = self.nodes[name]
            if not node.alive:
                continue
            if idx > 0:
                self.failovers += 1
            value = node.get(key)
            if value is not None:
                self.hits += 1
            else:
                self.misses += 1
            return value
        self.misses += 1
        return None

    def set(self, key: str, value: str, ttl: float, version: int | None = None) -> bool:
        """Write `key` with `ttl` to all alive copies. Returns True if any copy accepted it."""
        ttl_s = _check_positive_float(ttl, "ttl")
        accepted = False
        rejected = 0
        for name in self._owners_for(key):
            node = self.nodes[name]
            if not node.alive:
                continue
            if node.set(key, value, ttl_s, version=version):
                accepted = True
            else:
                rejected += 1
        self.stale_rejected += rejected
        return accepted

    def delete(self, key: str, version: int | None = None) -> None:
        """Invalidate `key` on all alive copies."""
        for name in self._owners_for(key):
            node = self.nodes[name]
            if node.alive:
                node.delete(key, version=version)

    def loads_per_node(self) -> dict[str, int]:
        return {name: node.requests for name, node in self.nodes.items()}

    def busiest_node(self) -> tuple[str, int]:
        loads = self.loads_per_node()
        name = max(loads, key=lambda n: loads[n])
        return name, loads[name]
