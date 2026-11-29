use cray_core::{
    AsyncDatagramReadExt, AsyncDatagramWriteExt, BoxedDatagram, DatagramDuplex, UdpSocket,
};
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
async fn oversized_message_is_truncated_not_split() {
    let (mut a, mut b) = DatagramDuplex::new(8);
    a.send(&[9u8; 100]).await.unwrap();
    a.send(&[7u8; 5]).await.unwrap();

    // small reader: first 10 bytes of the first message...
    let mut small = [0u8; 10];
    let n = b.recv(&mut small).await.unwrap();
    assert_eq!(n, 10);
    assert_eq!(&small, &[9u8; 10]);

    // ...and the next recv yields the NEXT message, not the remainder.
    let mut buf = [0u8; 64];
    let n = b.recv(&mut buf).await.unwrap();
    assert_eq!(n, 5);
    assert_eq!(&buf[..n], &[7u8; 5]);
}

#[tokio::test]
async fn dropped_peer_means_eof_and_broken_pipe() {
    let (mut a, b) = DatagramDuplex::new(8);
    drop(b);

    let mut buf = [0u8; 64];
    let n = a.recv(&mut buf).await.unwrap();
    assert_eq!(n, 0, "expected EOF after peer drop");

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
async fn zero_sized_read_buffer_consumes_message() {
    let (mut a, mut b) = DatagramDuplex::new(8);
    a.send(&[1u8; 10]).await.unwrap();
    a.send(&[2u8; 5]).await.unwrap();

    let mut empty: [u8; 0] = [];
    let n = b.recv(&mut empty).await.unwrap();
    assert_eq!(n, 0);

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
