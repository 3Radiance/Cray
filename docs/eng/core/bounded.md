# `bounded.rs`: maps with a size limit

Two maps with a fixed capacity: `BoundedMap` for single-thread use and
`BoundedDashMap` for concurrent use.

## `BoundedMap`

* `HashMap<K, V>` + `VecDeque<K>` insertion order + `cap`.
* `insert`: existing key is always updated in place (order unchanged); a new
  key is refused with `Err((key, value))` when `len >= cap`.
* `insert_evict`: existing key updated; otherwise evicts the oldest key (front
  of the order deque) and inserts the new one. If no key can be evicted
  (capacity zero), returns `Err(InsertError::Full)`.
* `remove` removes from both map and order; `get`, `contains_key`, `len`,
  `is_empty` are read-only.

## `BoundedDashMap`

Thread-safe variant built from a `DashMap<K, V>` plus two separate pieces:

* `len: AtomicUsize` — the logical number of entries. It exists because
  `DashMap` is sharded: its per-shard lengths cannot enforce one global cap
  atomically. `insert`/`insert_if_absent`/`insert_evict` reserve a slot with
  `try_update` (`n < cap` → `n + 1`) before inserting, so concurrent writers
  cannot overshoot the capacity. Every removal (`remove`, `remove_if`,
  `retain`, eviction) decrements it.
* `order: Mutex<VecDeque<K>>` — FIFO insertion queue for `insert_evict`.
  Entries can become stale when another thread removes a key, so eviction pops
  from the front until `map.remove` actually finds a live key, then falls back
  to an arbitrary map entry. `retain` rereads the map to drop stale keys from
  the queue.

`insert` updates an existing key without touching `order` or `len` and returns
`Ok(Some(old))`; a new key returns `Ok(None)`. `insert_if_absent` returns
`Ok(false)` for an existing key, `Ok(true)` when inserted and
`Err(InsertError::Full)` when full — DNS registration uses it so a concurrent
lookup never overwrites an existing entry. `get`/`get_mut` return `DashMap`
guards; `retain` runs the predicate under the map's shard locks and then
subtracts the removed count. `InsertError::Full` implements `Display`
(`"map is full"`) and `Error`.

The map deliberately does not expose a DashMap-style `entry` API: an external
occupied/vacant handle could bypass `len`/`order` accounting. Use `insert`,
`insert_if_absent`, `insert_evict` or `remove_if` instead.

Used by the DNS resolver map (`max_record`) and UDP session table
(`max_sessions`).
