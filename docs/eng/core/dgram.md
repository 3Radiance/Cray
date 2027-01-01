# `dgram.rs`: datagrams and UDP

## `DatagramDuplex`

Two connected ends in memory that preserve packet boundaries. Each direction is
an `mpsc::channel(bound)` of `Bytes`, so a packet is never split or coalesced.

```rust
let (a, b) = DatagramDuplex::new(64); // 64 packets buffered per direction
```

* `into_parts()` splits an end into `DatagramTx` and `DatagramRx`.
* `DatagramTx::try_send` copies the packet and tries to reserve a slot
  immediately; it fails with `TrySendError::Full` or `Closed` instead of waiting
  (used by the UDP listener so one slow session cannot stall the reader loop).
* `poll_send` on `DatagramTx` is the async version: it waits for capacity.
* If a packet is larger than the remaining read buffer, `poll_recv` fails with
  `InvalidData`; a closed channel yields `BrokenPipe`.

## `UdpSocket`

Wrapper around `tokio::net::UdpSocket` implementing the datagram traits.
`bind`, `local_addr`, `peer_addr`; `send`/`recv` (from the traits) require
`connect` first, while `send_to`/`recv_from` (plus `poll_send_to` /
`poll_recv_from`) take explicit addresses. `poll_send` treats a short send as
`WriteZero`; there is no partial datagram write. `as_fd`/`as_raw_fd` expose the
socket for `protect`/`SO_MARK`.

## `UdpListener`

`UdpListener::bind_with_timeouts_and_capacity(addr, gc_interval, idle_timeout,
cap)` binds the socket, starts the accept/session loop and a GC task. It keeps:

* `sessions: Arc<BoundedDashMap<SocketAddr, Session>>` — one entry per peer
  address, capped by `cap`; each `Session` has a `DatagramTx` and a `last` touch
  timestamp.
* an accept channel (capacity 64) delivering `(peer, DatagramDuplex)` to
  `accept()`.
* a `JoinSet` for the accept, GC and per-session send tasks (dropped with the
  listener).

### Packet path

1. The receive loop reads up to 65535 bytes with `recv_from`.
2. Existing peer: it clones the session's `DatagramTx` and `try_send`s the
   packet. Success updates `last`; a full queue drops this packet; a closed
   channel removes the session.
3. New peer: creates `DatagramDuplex::new(64)`, splits off the session side,
   checks capacity by inserting into `sessions`, sends the first packet into
   the session queue and pushes `(addr, duplex)` to the accept channel. If the
   session table is full, the newcomer is dropped and existing sessions stay.
   If the accept channel is full, the session is removed.
4. `accept()` returns `(address, DatagramDuplex)`; the layer above runs the rest
   of the chain for that session. Responses written to the duplex are read by a
   per-session send task and sent back with `send_to`; send errors remove the
   session.

The idle GC runs every `gc_interval` and removes sessions whose last activity
(inbound packet or outbound send) is older than `idle_timeout`. Per-session send
tasks finish when the session channel closes; the accept loop reaps completed
`JoinSet` entries with `try_join_next` whenever it reads the next packet.
`session_count()` returns `sessions.len()`, `local_addr()` exposes the bound
address. `unpack_or_log` logs a failed socket operation and returns `None`.
