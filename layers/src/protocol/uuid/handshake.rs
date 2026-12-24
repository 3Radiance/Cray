use anyhow::{Result, bail, ensure};
use bytes::{BufMut, BytesMut};
use cray_core::ConnectRequest;
use std::net::IpAddr;
use std::str::FromStr;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub async fn client_handshake<W>(uuid: &[u8], wire: &mut W, port: u16, addr: &str) -> Result<()>
where
    W: AsyncRead + AsyncWrite + Unpin + Send + Sync,
{
    let mut buf = BytesMut::new();
    buf.put(uuid); // uuid
    buf.put_u8(1); // cmd 1 = tcp 2 = udp
    buf.put_u16(port); // port

    match IpAddr::from_str(addr) {
        Ok(IpAddr::V4(ipv4)) => {
            buf.put_u8(1); // ATYP 1 = IPv4
            buf.put(&ipv4.octets()[..]); // 4 bytes IP
        }
        Ok(IpAddr::V6(ipv6)) => {
            buf.put_u8(4); // ATYP 4 = IPv6
            buf.put(&ipv6.octets()[..]); // 16 bytes IP
        }
        Err(_) => {
            // If not IP, then this is a domain name (ATYP 3)
            buf.put_u8(3); // ATYP 3 = Domain
            buf.put_u8(addr.len() as u8); // domain length
            buf.put(addr.as_bytes()); // domain bytes
        }
    }

    wire.write_all(&buf).await?;
    Ok(())
}
pub async fn server_handshake<P>(uuid: &[u8], plain: &mut P) -> Result<ConnectRequest>
where
    P: AsyncRead + AsyncWrite + Unpin + Send + Sync,
{
    let mut recv_uuid = [0u8; 16];
    plain.read_exact(&mut recv_uuid).await?;

    ensure!(btls::memcmp::eq(&recv_uuid, uuid), "bad uuid");

    let mut cmd = [0u8; 1];
    plain.read_exact(&mut cmd).await?;
    ensure!(cmd[0] == 1, "unsupported cmd {}", cmd[0]);

    let mut port = [0u8; 2];
    plain.read_exact(&mut port).await?;

    let mut atyp = [0u8; 1];
    plain.read_exact(&mut atyp).await?;

    let addr = match atyp[0] {
        1 => {
            let mut addr = [0u8; 4];
            plain.read_exact(&mut addr).await?;
            IpAddr::from(addr).to_string()
        }
        4 => {
            let mut addr = [0u8; 16];
            plain.read_exact(&mut addr).await?;
            IpAddr::from(addr).to_string()
        }
        3 => {
            let mut addr_len = [0u8; 1];
            plain.read_exact(&mut addr_len).await?;
            let addr_len = addr_len[0];
            let mut addr = vec![0u8; addr_len as usize];
            plain.read_exact(&mut addr).await?;
            String::from_utf8(addr)?
        }
        _ => bail!("Invalid ATYP"),
    };

    Ok(ConnectRequest {
        addr,
        port: u16::from_be_bytes(port),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
