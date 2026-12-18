use cray_core::{
    AsyncDatagramReadExt, AsyncDatagramWriteExt, BoxedDatagram, DatagramDuplex, UdpListener,
    UdpSocket,
};
use std::net::SocketAddr;
use std::time::Duration;

fn msg(i: usize, len: usize) -> Vec<u8> {
    vec![(i % 251) as u8; len]
}

fn chunk_lens() -> Vec<usize> {
    (0..1024).map(|i| 1 + (i * 37) % 4096).collect()
}

#[tokio::test]
async fn duplex_keeps_boundaries_over_megabytes() {
    let (mut a, mut b) = DatagramDuplex::new(64);
    let lens = chunk_lens();
    let total: usize = lens.iter().sum();
    assert!(total > 2_000_000, "want megabytes, got {total}");

    let tx_lens = lens.clone();
    let tx = tokio::spawn(async move {
        for (i, &len) in tx_lens.iter().enumerate() {
            a.send(&msg(i, len)).await.unwrap();
        }
    });

    let mut got_bytes = 0usize;
    let mut got_msgs = 0usize;
    let mut buf = vec![0u8; 65536];
    for (i, &len) in lens.iter().enumerate() {
        let n = b.recv(&mut buf).await.unwrap();
        assert_eq!(n, len, "message {i} glued or split");
        assert_eq!(&buf[..n], &msg(i, len)[..], "message {i} corrupted");
        got_bytes += n;
        got_msgs += 1;
    }
    tx.await.unwrap();
    assert_eq!(got_msgs, lens.len());
    assert_eq!(got_bytes, total);
}

#[tokio::test]
async fn oversized_message_errors_and_drops() {
    let (mut a, mut b) = DatagramDuplex::new(8);
    a.send(&[9u8; 100]).await.unwrap();
    a.send(&[7u8; 5]).await.unwrap();

    // small reader: oversized message errors instead of truncating...
    let mut small = [0u8; 10];
    let e = b.recv(&mut small).await.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);

    // ...the oversized message is dropped, next recv yields the NEXT message.
    let mut buf = [0u8; 64];
    let n = b.recv(&mut buf).await.unwrap();
    assert_eq!(n, 5);
    assert_eq!(&buf[..n], &[7u8; 5]);
}

#[tokio::test]
async fn dropped_peer_means_broken_pipe() {
    let (mut a, b) = DatagramDuplex::new(8);
    drop(b);

    let mut buf = [0u8; 64];
    let e = a.recv(&mut buf).await.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe);

    let r = a.send(b"hi").await;
    assert!(r.is_err(), "expected BrokenPipe after peer drop");
}

#[tokio::test]
async fn full_channel_blocks_sender() {
    let (mut a, mut b) = DatagramDuplex::new(1);
    a.send(b"one").await.unwrap();

    let stalled = tokio::time::timeout(Duration::from_millis(50), a.send(b"two")).await;
    assert!(stalled.is_err(), "send completed despite a full channel");

    let mut buf = [0u8; 64];
    let n = b.recv(&mut buf).await.unwrap();
    assert_eq!(&buf[..n], b"one");

    a.send(b"two").await.unwrap();
    let n = b.recv(&mut buf).await.unwrap();
    assert_eq!(&buf[..n], b"two");
}

#[tokio::test]
async fn bidirectional_ping_pong() {
    let (mut a, mut b) = DatagramDuplex::new(16);
    let mut buf = [0u8; 64];

    for i in 0u8..100 {
        a.send(&[i; 7]).await.unwrap();
        let n = b.recv(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], &[i; 7]);

        b.send(&[255 - i; 9]).await.unwrap();
        let n = a.recv(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], &[255 - i; 9]);
    }
}

#[tokio::test]
async fn empty_datagram_roundtrips_as_zero() {
    let (mut a, mut b) = DatagramDuplex::new(8);
    a.send(b"").await.unwrap();

    let mut buf = [0u8; 64];
    let n = b.recv(&mut buf).await.unwrap();
    assert_eq!(n, 0);
}

#[tokio::test]
async fn zero_sized_read_buffer_errors_and_consumes_message() {
    let (mut a, mut b) = DatagramDuplex::new(8);
    a.send(&[1u8; 10]).await.unwrap();
    a.send(&[2u8; 5]).await.unwrap();

    let mut empty: [u8; 0] = [];
    let e = b.recv(&mut empty).await.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);

    let mut buf = [0u8; 64];
    let n = b.recv(&mut buf).await.unwrap();
    assert_eq!(n, 5);
    assert_eq!(&buf[..n], &[2u8; 5]);
}

#[tokio::test]
async fn boxed_datagram_still_object_safe() {
    let (mut a, b) = DatagramDuplex::new(8);
    let mut boxed: BoxedDatagram = Box::pin(b);

    a.send(b"hello-boxed").await.unwrap();

    let n = {
        use std::future::poll_fn;
        use std::pin::Pin;
        use tokio::io::ReadBuf;
        let mut buf = [0u8; 64];
        let mut rb = ReadBuf::new(&mut buf);
        poll_fn(|cx| Pin::new(&mut boxed).poll_recv(cx, &mut rb))
            .await
            .unwrap();
        rb.filled().len()
    };
    assert_eq!(n, b"hello-boxed".len());
}

async fn echo_once(
    d: &mut (impl AsyncDatagramReadExt + AsyncDatagramWriteExt + Unpin),
    buf: &mut [u8],
) -> usize {
    let n = d.recv(buf).await.unwrap();

    let owned = buf[..n].to_vec();
    d.send(&owned).await.unwrap();
    n
}

#[tokio::test]
async fn generic_echo_over_traits() {
    let (mut a, mut b) = DatagramDuplex::new(8);
    a.send(b"echo-me").await.unwrap();

    let mut buf = [0u8; 64];
    let n = echo_once(&mut b, &mut buf).await;
    assert_eq!(&buf[..n], b"echo-me");

    let mut back = [0u8; 64];
    let n = a.recv(&mut back).await.unwrap();
    assert_eq!(&back[..n], b"echo-me");
}

// --- real UDP socket through the same traits ---

async fn udp_pair() -> (UdpSocket, UdpSocket) {
    let a = UdpSocket::bind("127.0.0.1:0".to_string()).await.unwrap();
    let b = UdpSocket::bind("127.0.0.1:0".to_string()).await.unwrap();
    let a_addr = a.local_addr().unwrap().to_string();
    let b_addr = b.local_addr().unwrap().to_string();
    a.connect(b_addr).await.unwrap();
    b.connect(a_addr).await.unwrap();
    (a, b)
}

async fn udp_recv(d: &mut UdpSocket, buf: &mut [u8]) -> usize {
    tokio::time::timeout(Duration::from_secs(2), d.recv(buf))
        .await
        .expect("udp recv timed out")
        .unwrap()
}

#[tokio::test]
async fn udp_keeps_boundaries() {
    let (mut a, mut b) = udp_pair().await;
    let mut buf = vec![0u8; 65536];

    for (i, &len) in chunk_lens().iter().enumerate().take(128) {
        let want = msg(i, len);
        a.send(&want).await.unwrap();
        let n = udp_recv(&mut b, &mut buf).await;
        assert_eq!(n, len, "message {i} glued or split");
        assert_eq!(&buf[..n], &want[..]);
    }
}

#[tokio::test]
async fn udp_truncation_drops_tail() {
    let (mut a, mut b) = udp_pair().await;
    a.send(&[9u8; 100]).await.unwrap();
    a.send(&[7u8; 5]).await.unwrap();

    let mut small = [0u8; 10];
    let n = udp_recv(&mut b, &mut small).await;
    assert_eq!(n, 10);
    assert_eq!(&small, &[9u8; 10]);

    let mut buf = [0u8; 64];
    let n = udp_recv(&mut b, &mut buf).await;
    assert_eq!(n, 5);
    assert_eq!(&buf[..n], &[7u8; 5]);
}

#[tokio::test]
async fn udp_empty_datagram() {
    let (mut a, mut b) = udp_pair().await;
    a.send(b"").await.unwrap();
    let mut buf = [0u8; 64];
    let n = udp_recv(&mut b, &mut buf).await;
    assert_eq!(n, 0);
}

#[tokio::test]
async fn udp_send_without_connect_fails() {
    let mut lonely = UdpSocket::bind("127.0.0.1:0".to_string()).await.unwrap();
    let r = lonely.send(b"hi").await;
    assert!(r.is_err(), "expected ENOTCONN without connect");
}

#[tokio::test]
async fn udp_generic_echo_over_traits() {
    let (mut a, mut b) = udp_pair().await;
    a.send(b"echo-me").await.unwrap();

    let mut buf = [0u8; 64];
    let n = echo_once(&mut b, &mut buf).await;
    assert_eq!(&buf[..n], b"echo-me");

    let mut back = [0u8; 64];
    let n = udp_recv(&mut a, &mut back).await;
    assert_eq!(&back[..n], b"echo-me");
}

// --- UdpListener (virtual sessions over one real socket) ---

const LISTENER_TIMEOUT: Duration = Duration::from_secs(2);

async fn bind_listener() -> (UdpListener, SocketAddr) {
    let l = UdpListener::bind_with_timeouts_and_capacity(
        "127.0.0.1:0",
        Duration::from_secs(10),
        Duration::from_secs(120),
        1000,
    )
    .await
    .unwrap();
    let addr = l.local_addr().unwrap();
    (l, addr)
}

async fn bind_listener_with_gc(
    gc_interval: Duration,
    idle_timeout: Duration,
) -> (UdpListener, SocketAddr) {
    bind_listener_with_gc_cap(gc_interval, idle_timeout, 100).await
}

async fn bind_listener_with_gc_cap(
    gc_interval: Duration,
    idle_timeout: Duration,
    cap: usize,
) -> (UdpListener, SocketAddr) {
    let l =
        UdpListener::bind_with_timeouts_and_capacity("127.0.0.1:0", gc_interval, idle_timeout, cap)
            .await
            .unwrap();
    let addr = l.local_addr().unwrap();
    (l, addr)
}

async fn new_client(server: SocketAddr) -> UdpSocket {
    let c = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    c.connect(server).await.unwrap();
    c
}

async fn accept_one(l: &mut UdpListener) -> (SocketAddr, cray_core::DatagramDuplex) {
    tokio::time::timeout(LISTENER_TIMEOUT, l.accept())
        .await
        .expect("accept timed out")
        .unwrap()
}

async fn server_recv(d: &mut cray_core::DatagramDuplex, buf: &mut [u8]) -> usize {
    tokio::time::timeout(LISTENER_TIMEOUT, d.recv(buf))
        .await
        .expect("server recv timed out")
        .unwrap()
}

async fn client_recv(c: &UdpSocket, buf: &mut [u8]) -> (usize, SocketAddr) {
    tokio::time::timeout(LISTENER_TIMEOUT, c.recv_from(buf))
        .await
        .expect("client recv timed out")
        .unwrap()
}

#[tokio::test]
async fn listener_accept_yields_peer_addr_and_first_packet() {
    let (mut listener, server_addr) = bind_listener().await;
    let mut client = new_client(server_addr).await;
    let client_addr = client.local_addr().unwrap();

    client.send(b"hello").await.unwrap();

    let (peer, mut session) = accept_one(&mut listener).await;
    assert_eq!(peer, client_addr, "accept must report real peer addr");

    let mut buf = [0u8; 64];
    let n = server_recv(&mut session, &mut buf).await;
    assert_eq!(&buf[..n], b"hello");
}

#[tokio::test]
async fn listener_session_echoes_back_to_same_peer() {
    let (mut listener, server_addr) = bind_listener().await;
    let mut client = new_client(server_addr).await;

    client.send(b"ping").await.unwrap();
    let (_, mut session) = accept_one(&mut listener).await;

    let mut buf = [0u8; 64];
    let n = server_recv(&mut session, &mut buf).await;
    assert_eq!(&buf[..n], b"ping");

    // server -> client goes through the per-session forwarder
    session.send(b"pong").await.unwrap();

    let mut back = [0u8; 64];
    let (n, from) = client_recv(&client, &mut back).await;
    assert_eq!(&back[..n], b"pong");
    assert_eq!(from, server_addr);
}

#[tokio::test]
async fn listener_second_packet_from_same_peer_reuses_session() {
    let (mut listener, server_addr) = bind_listener().await;
    let mut client = new_client(server_addr).await;

    client.send(b"one").await.unwrap();
    let (_, mut session) = accept_one(&mut listener).await;
    let mut buf = [0u8; 64];
    let n = server_recv(&mut session, &mut buf).await;
    assert_eq!(&buf[..n], b"one");

    // second packet must land in the SAME session, not produce a new accept
    client.send(b"two").await.unwrap();
    let n = server_recv(&mut session, &mut buf).await;
    assert_eq!(&buf[..n], b"two");

    let again = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
    assert!(again.is_err(), "no second accept expected for known peer");
}

#[tokio::test]
async fn listener_two_clients_get_separate_sessions() {
    let (mut listener, server_addr) = bind_listener().await;
    let mut a = new_client(server_addr).await;
    let mut b = new_client(server_addr).await;
    let a_addr = a.local_addr().unwrap();
    let b_addr = b.local_addr().unwrap();
    assert_ne!(a_addr, b_addr);

    a.send(b"a1").await.unwrap();
    let (peer_a, mut sess_a) = accept_one(&mut listener).await;
    assert_eq!(peer_a, a_addr);

    b.send(b"b1").await.unwrap();
    let (peer_b, mut sess_b) = accept_one(&mut listener).await;
    assert_eq!(peer_b, b_addr);

    // packets must not cross between sessions
    a.send(b"a2").await.unwrap();
    b.send(b"b2").await.unwrap();

    let mut buf = [0u8; 64];
    let n = server_recv(&mut sess_a, &mut buf).await;
    assert_eq!(&buf[..n], b"a1");
    let n = server_recv(&mut sess_a, &mut buf).await;
    assert_eq!(&buf[..n], b"a2");

    let n = server_recv(&mut sess_b, &mut buf).await;
    assert_eq!(&buf[..n], b"b1");
    let n = server_recv(&mut sess_b, &mut buf).await;
    assert_eq!(&buf[..n], b"b2");

    // replies go back to the right peer
    sess_a.send(b"for-a").await.unwrap();
    sess_b.send(b"for-b").await.unwrap();

    let mut back = [0u8; 64];
    let (n, _) = client_recv(&a, &mut back).await;
    assert_eq!(&back[..n], b"for-a");
    let (n, _) = client_recv(&b, &mut back).await;
    assert_eq!(&back[..n], b"for-b");
}

#[tokio::test]
async fn listener_session_keeps_datagram_boundaries() {
    let (mut listener, server_addr) = bind_listener().await;
    let mut client = new_client(server_addr).await;

    let lens = [1usize, 7, 64, 512, 1400];
    for (i, &len) in lens.iter().enumerate() {
        client.send(&vec![i as u8; len]).await.unwrap();
    }

    let (_, mut session) = accept_one(&mut listener).await;
    let mut buf = vec![0u8; 65535];
    for (i, &len) in lens.iter().enumerate() {
        let n = server_recv(&mut session, &mut buf).await;
        assert_eq!(n, len, "datagram {i} glued or split");
        assert_eq!(&buf[..n], &vec![i as u8; len][..]);
    }
}

#[tokio::test]
async fn listener_slow_session_consumer_drops_tail_keeps_order() {
    let (mut listener, server_addr) = bind_listener().await;
    let mut client = new_client(server_addr).await;

    // flood while nobody reads the session: the loop must not stall.
    // The drain below runs concurrently with the loop, so the exact
    // count depends on relative speeds; what must hold deterministically:
    // head packet is never lost, order is preserved, no dups.
    const FLOOD: u32 = 200;
    for i in 0..FLOOD {
        client.send(&i.to_be_bytes()).await.unwrap();
    }

    let (_, mut session) = accept_one(&mut listener).await;

    let mut got = Vec::new();
    let mut buf = [0u8; 64];
    loop {
        match tokio::time::timeout(Duration::from_millis(300), session.recv(&mut buf)).await {
            Ok(Ok(n)) => got.push(u32::from_be_bytes(buf[..n].try_into().unwrap())),
            _ => break,
        }
    }
    assert!(!got.is_empty(), "at least the head packet must arrive");
    assert_eq!(got[0], 0, "head packet is never dropped");
    assert!(got.len() as u32 <= FLOOD, "no duplicates allowed");
    for w in got.windows(2) {
        assert!(w[0] < w[1], "order must be preserved, got {got:?}");
    }
}

#[tokio::test]
async fn datagram_tx_try_send_full_and_closed() {
    use tokio::sync::mpsc::error::TrySendError;

    let (a, mut peer) = cray_core::DatagramDuplex::new(2);
    let (tx, rx) = a.into_parts();
    // NOTE: `peer` must stay alive: tx feeds peer's buffer; dropping peer
    // would turn every try_send into Closed instead of Full.

    // bound 2: two try_sends fit, third reports Full (drop-tail signal)
    tx.try_send(b"a").unwrap();
    tx.try_send(b"b").unwrap();
    assert!(matches!(tx.try_send(b"c"), Err(TrySendError::Full(()))));

    // draining one slot makes room again
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(LISTENER_TIMEOUT, peer.recv(&mut buf))
        .await
        .expect("peer recv timed out")
        .unwrap();
    assert_eq!(&buf[..n], b"a");
    tx.try_send(b"c").unwrap();

    // dropping the receiver turns try_send into Closed
    drop(peer);
    drop(rx);
    assert!(matches!(tx.try_send(b"d"), Err(TrySendError::Closed(()))));
}

#[tokio::test]
async fn listener_slow_consumer_does_not_block_other_peers() {
    let (mut listener, server_addr) = bind_listener().await;
    let mut a = new_client(server_addr).await;
    let mut b = new_client(server_addr).await;

    // A floods while nobody reads its session.
    for i in 0..200u32 {
        a.send(&i.to_be_bytes()).await.unwrap();
    }
    // B sends a single packet after the flood.
    b.send(b"b1").await.unwrap();

    // both sessions must still be accepted promptly: A's full channel
    // must not stall the demux loop.
    let (peer_a, mut sess_a) = accept_one(&mut listener).await;
    assert_eq!(peer_a, a.local_addr().unwrap());
    let (peer_b, mut sess_b) = accept_one(&mut listener).await;
    assert_eq!(peer_b, b.local_addr().unwrap());

    let mut buf = [0u8; 64];
    let n = server_recv(&mut sess_b, &mut buf).await;
    assert_eq!(&buf[..n], b"b1");

    // and the way back still works
    sess_b.send(b"for-b").await.unwrap();
    let (n, _) = client_recv(&b, &mut buf).await;
    assert_eq!(&buf[..n], b"for-b");

    // A's head window is intact
    let n = server_recv(&mut sess_a, &mut buf).await;
    assert_eq!(&buf[..n], &0u32.to_be_bytes());
}

#[tokio::test]
async fn listener_drop_tears_down_sessions() {
    let (mut listener, server_addr) = bind_listener().await;
    let mut client = new_client(server_addr).await;

    client.send(b"one").await.unwrap();
    let (_, mut session) = accept_one(&mut listener).await;
    let mut buf = [0u8; 64];
    let n = server_recv(&mut session, &mut buf).await;
    assert_eq!(&buf[..n], b"one");

    // tasks live in the listener's JoinSets: dropping it aborts the demux
    // loop and the per-session forwarders, the app side observes closed
    // channels. Sleep lets the aborts land before probing.
    drop(listener);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let e = session.recv(&mut buf).await.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe);
    let e = session.send(b"late").await.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe);
}

#[tokio::test]
async fn listener_gc_drops_idle_session() {
    // Short real GC timeouts: no pause() (paused clock + real UDP flakes).
    let (mut listener, server_addr) =
        bind_listener_with_gc(Duration::from_millis(25), Duration::from_millis(300)).await;
    let mut client = new_client(server_addr).await;

    client.send(b"one").await.unwrap();
    let (peer, mut old) = accept_one(&mut listener).await;
    assert_eq!(peer, client.local_addr().unwrap());
    let mut buf = [0u8; 64];
    let n = server_recv(&mut old, &mut buf).await;
    assert_eq!(&buf[..n], b"one");

    // outlive the idle timeout: the GC must reap the session.
    tokio::time::sleep(Duration::from_millis(800)).await;

    // the reaped session reports a closed channel...
    let e = old.recv(&mut buf).await.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe);

    // ...and the next packet from the same peer starts a fresh session.
    client.send(b"two").await.unwrap();
    let (peer2, mut fresh) = accept_one(&mut listener).await;
    assert_eq!(peer2, peer);
    let n = server_recv(&mut fresh, &mut buf).await;
    assert_eq!(&buf[..n], b"two");
}

#[tokio::test]
async fn listener_gc_keeps_active_session() {
    // Client->server keepalives touch the session on every packet, so it
    // must survive many real GC ticks (25ms) without being re-created.
    let (mut listener, server_addr) =
        bind_listener_with_gc(Duration::from_millis(25), Duration::from_millis(300)).await;
    let mut client = new_client(server_addr).await;

    client.send(b"one").await.unwrap();
    let (peer, mut session) = accept_one(&mut listener).await;
    assert_eq!(peer, client.local_addr().unwrap());
    let mut buf = [0u8; 64];
    let n = server_recv(&mut session, &mut buf).await;
    assert_eq!(&buf[..n], b"one");

    // keepalive well inside the idle timeout, across many GC ticks.
    for i in 0..8u32 {
        client.send(&i.to_be_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        let n = server_recv(&mut session, &mut buf).await;
        assert_eq!(&buf[..n], &i.to_be_bytes());
    }

    // still the same session: no second accept pending.
    let res = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
    assert!(res.is_err(), "active session must not be re-created");
}

#[tokio::test]
async fn listener_gc_keeps_downloading_session() {
    // Server->client traffic touches the session in the forwarder, so a
    // downloading session must survive; a later client->server packet must
    // land in the SAME session, not a fresh accept.
    let (mut listener, server_addr) =
        bind_listener_with_gc(Duration::from_millis(25), Duration::from_millis(300)).await;
    let mut client = new_client(server_addr).await;
    client.send(b"get").await.unwrap();
    let (_, mut session) = accept_one(&mut listener).await;
    let mut buf = [0u8; 64];
    server_recv(&mut session, &mut buf).await;

    for _ in 0..8 {
        session.send(b"data").await.unwrap();
        client_recv(&client, &mut buf).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    client.send(b"still").await.unwrap();
    let n = server_recv(&mut session, &mut buf).await;
    assert_eq!(&buf[..n], b"still");

    // still the same session: no second accept pending.
    let res = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
    assert!(res.is_err(), "downloading session must not be re-created");
}

#[tokio::test]
async fn listener_cap_full_drops_newcomer_keeps_established() {
    // cap=1: the second peer's packet is dropped, no accept is emitted,
    // and the established session keeps working.
    let (mut listener, server_addr) =
        bind_listener_with_gc_cap(Duration::from_millis(25), Duration::from_millis(300), 1).await;
    let mut a = new_client(server_addr).await;
    let mut b = new_client(server_addr).await;

    a.send(b"a1").await.unwrap();
    let (peer_a, mut sess_a) = accept_one(&mut listener).await;
    assert_eq!(peer_a, a.local_addr().unwrap());
    let mut buf = [0u8; 64];
    let n = server_recv(&mut sess_a, &mut buf).await;
    assert_eq!(&buf[..n], b"a1");

    // table full: B's packet must not produce an accept...
    b.send(b"b1").await.unwrap();
    let res = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
    assert!(res.is_err(), "full table must not emit accept for newcomer");

    // ...and the established session is untouched.
    a.send(b"a2").await.unwrap();
    let n = server_recv(&mut sess_a, &mut buf).await;
    assert_eq!(&buf[..n], b"a2");
}

#[tokio::test]
async fn listener_cap_frees_after_gc_turnover() {
    // cap=1: once the idle session is reaped, a waiting peer gets in.
    let (mut listener, server_addr) =
        bind_listener_with_gc_cap(Duration::from_millis(25), Duration::from_millis(300), 1).await;
    let mut a = new_client(server_addr).await;
    let mut b = new_client(server_addr).await;

    a.send(b"a1").await.unwrap();
    let (_, mut sess_a) = accept_one(&mut listener).await;
    let mut buf = [0u8; 64];
    server_recv(&mut sess_a, &mut buf).await;

    // B knocked while full: dropped, no accept.
    b.send(b"b1").await.unwrap();
    let res = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
    assert!(res.is_err(), "full table must not emit accept for newcomer");

    // outlive the idle timeout: A's session is reaped...
    tokio::time::sleep(Duration::from_millis(800)).await;
    let e = sess_a.recv(&mut buf).await.unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe);

    // ...and B's retry starts a fresh session.
    b.send(b"b2").await.unwrap();
    let (peer_b, mut sess_b) = accept_one(&mut listener).await;
    assert_eq!(peer_b, b.local_addr().unwrap());
    let n = server_recv(&mut sess_b, &mut buf).await;
    assert_eq!(&buf[..n], b"b2");
}

#[tokio::test]
async fn garbage_sessions_do_not_block_legit_client() {
    let mut l = UdpListener::bind_with_timeouts_and_capacity(
        "127.0.0.1:0",
        Duration::from_millis(50),
        Duration::from_millis(300),
        100,
    )
    .await
    .unwrap();
    let addr = l.local_addr().unwrap();

    // Garbage flood from a side task: 1000 clients, each its own port.
    let flood_done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let flood_done = flood_done.clone();
        tokio::spawn(async move {
            for _ in 0..1000 {
                if let Ok(s) = UdpSocket::bind("127.0.0.1:0").await {
                    let _ = s.send_to(b"x", addr).await;
                }
            }
            flood_done.store(true, std::sync::atomic::Ordering::SeqCst);
        });
    }

    // Upper layer in THIS task: accept sessions, drop garbage ones, and
    // every tick verify dropped sessions really leave the listener map.
    let mut handlers = tokio::task::JoinSet::new();
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    tick.tick().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        tokio::select! {
            res = l.accept() => {
                let Ok((_, mut dup)) = res else { break };
                handlers.spawn(async move {
                    let mut buf = [0u8; 64];
                    // first packet decides: garbage -> dup dropped on return
                    let _ = dup.recv(&mut buf).await;
                });
            }
            _ = tick.tick() => {
                while handlers.try_join_next().is_some() {}
                if flood_done.load(std::sync::atomic::Ordering::SeqCst)
                    && l.session_count() == 0
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "garbage sessions never left the listener map ({} left)",
                    l.session_count()
                );
            }
        }
    }
    assert_eq!(
        l.session_count(),
        0,
        "dropped sessions must not sit in the map"
    );

    // Honest client must get a session right away.
    let mut good = new_client(addr).await;
    good.send(b"valid").await.unwrap();

    let (_, mut session) = accept_one(&mut l).await;
    let mut buf = [0u8; 64];
    let n = server_recv(&mut session, &mut buf).await;
    assert_eq!(&buf[..n], b"valid");
    session.send(b"ok").await.unwrap();

    let mut reply = [0u8; 2];
    let n = tokio::time::timeout(Duration::from_secs(3), good.recv(&mut reply))
        .await
        .expect("reply timed out")
        .unwrap();
    assert_eq!(&reply[..n], b"ok");
}
