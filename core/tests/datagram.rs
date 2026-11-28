use cray_core::{AsyncDatagramRead, AsyncDatagramWrite, DatagramDuplex};
use std::future::poll_fn;
use std::pin::Pin;
use std::time::Duration;
use tokio::io::ReadBuf;

async fn send(d: &mut DatagramDuplex, m: &[u8]) {
    poll_fn(|cx| Pin::new(&mut *d).poll_send(cx, m))
        .await
        .unwrap();
}

async fn recv(d: &mut DatagramDuplex, buf: &mut [u8]) -> usize {
    let mut rb = ReadBuf::new(buf);
    let before = rb.filled().len();
    poll_fn(|cx| Pin::new(&mut *d).poll_recv(cx, &mut rb))
        .await
        .unwrap();
    rb.filled().len() - before
}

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
            send(&mut a, &msg(i, len)).await;
        }
    });

    let mut got_bytes = 0usize;
    let mut got_msgs = 0usize;
    let mut buf = vec![0u8; 65536];
    for (i, &len) in lens.iter().enumerate() {
        let n = recv(&mut b, &mut buf).await;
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
    send(&mut a, &[9u8; 100]).await;
    send(&mut a, &[7u8; 5]).await;

    // small reader: first 10 bytes of the first message...
    let mut small = [0u8; 10];
    let n = recv(&mut b, &mut small).await;
    assert_eq!(n, 10);
    assert_eq!(&small, &[9u8; 10]);

    // ...and the next recv yields the NEXT message, not the remainder.
    let mut buf = [0u8; 64];
    let n = recv(&mut b, &mut buf).await;
    assert_eq!(n, 5);
    assert_eq!(&buf[..n], &[7u8; 5]);
}

#[tokio::test]
async fn dropped_peer_means_eof_and_broken_pipe() {
    let (mut a, b) = DatagramDuplex::new(8);
    drop(b);

    let mut buf = [0u8; 64];
    let n = recv(&mut a, &mut buf).await;
    assert_eq!(n, 0, "expected EOF after peer drop");

    let r = poll_fn(|cx| Pin::new(&mut a).poll_send(cx, b"hi")).await;
    assert!(r.is_err(), "expected BrokenPipe after peer drop");
}

#[tokio::test]
async fn full_channel_blocks_sender() {
    let (mut a, mut b) = DatagramDuplex::new(1);
    send(&mut a, b"one").await;

    let stalled = tokio::time::timeout(Duration::from_millis(50), async {
        send(&mut a, b"two").await;
    })
    .await;
    assert!(stalled.is_err(), "send completed despite a full channel");

    let mut buf = [0u8; 64];
    let n = recv(&mut b, &mut buf).await;
    assert_eq!(&buf[..n], b"one");

    send(&mut a, b"two").await;
    let n = recv(&mut b, &mut buf).await;
    assert_eq!(&buf[..n], b"two");
}
