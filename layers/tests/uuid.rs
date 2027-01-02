use cray_layers::protocol::uuid::handshake::{client_handshake, server_handshake};

#[tokio::test]
async fn handshake_roundtrips_domain_ipv4_and_ipv6() {
    let uuid = [7u8; 16];
    for (addr, port, want_addr) in [
        ("example.com", 443u16, "example.com"),
        ("192.0.2.55", 8443, "192.0.2.55"),
        ("2001:db8::1", 53, "2001:db8::1"),
    ] {
        let (mut client, mut server) = tokio::io::duplex(64);
        client_handshake(&uuid, &mut client, port, addr)
            .await
            .unwrap();
        let req = server_handshake(&uuid, &mut server).await.unwrap();
        assert_eq!(req.addr, want_addr);
        assert_eq!(req.port, port);
    }
}

#[tokio::test]
async fn handshake_rejects_wrong_uuid() {
    let (mut client, mut server) = tokio::io::duplex(64);
    client_handshake(&[7u8; 16], &mut client, 443, "example.com")
        .await
        .unwrap();
    let err = server_handshake(&[9u8; 16], &mut server).await.unwrap_err();
    assert!(err.to_string().contains("bad uuid"), "{err:#}");
}
