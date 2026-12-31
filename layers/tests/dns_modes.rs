//! Pure-logic tests for dns lookup helpers: host/port stripping, record
//! choice per domain mode, IP selection per mode and ECH handling.
//! These call the helpers directly with an explicit `DomainMode`, so no
//! global mode state is involved.

use cray_layers::dns::maps::{DNSReq, DNSRes, DomainMode};
use cray_layers::dns::{check_domain_ip, check_response, choice_record, strip_host_port};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

const V4: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);
const V6: Ipv6Addr = Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1);
const ECH_BYTES: [u8; 3] = [0xAA, 0xBB, 0xCC];

fn https_res(ip4: Option<Ipv4Addr>, ip6: Option<Ipv6Addr>, ech: Option<Vec<u8>>) -> DNSRes {
    DNSRes::ResolvedHTTPS {
        ip4,
        ip6,
        ech,
        expires_at: tokio::time::Instant::now() + Duration::from_secs(300),
    }
}

#[test]
fn strip_host_port_cases() {
    for (input, want) in [
        ("example.com", ("example.com", "")),
        ("example.com:443", ("example.com", "443")),
        ("93.184.215.14", ("93.184.215.14", "")),
        ("93.184.215.14:443", ("93.184.215.14", "443")),
        ("::1", ("::1", "")),
        ("2001:db8::1", ("2001:db8::1", "")),
        ("[::1]", ("::1", "")),
        ("[::1]:443", ("::1", "443")),
        ("[2001:db8::1]:8443", ("2001:db8::1", "8443")),
    ] {
        assert_eq!(strip_host_port(input), want, "input={input}");
    }
}

#[test]
fn choice_record_maps_modes_and_ech() {
    for mode in [
        DomainMode::OnlyIpv4,
        DomainMode::OnlyIpv6,
        DomainMode::DualStack,
    ] {
        assert_eq!(
            choice_record("example.com", true, &mode),
            DNSReq::HTTPS {
                domain: "example.com".into()
            },
            "ech=true must force HTTPS in mode {mode:?}"
        );
    }
    assert_eq!(
        choice_record("example.com", false, &DomainMode::OnlyIpv4),
        DNSReq::A {
            domain: "example.com".into()
        }
    );
    assert_eq!(
        choice_record("example.com", false, &DomainMode::OnlyIpv6),
        DNSReq::AAAA {
            domain: "example.com".into()
        }
    );
    assert_eq!(
        choice_record("example.com", false, &DomainMode::DualStack),
        DNSReq::HTTPS {
            domain: "example.com".into()
        }
    );
}

#[test]
fn check_domain_ip_mode_matrix() {
    // OnlyIpv4: v4 hint wins, v6-only is an error.
    assert_eq!(
        check_domain_ip(Some(V4), None, &DomainMode::OnlyIpv4).unwrap(),
        IpAddr::V4(V4)
    );
    assert!(check_domain_ip(Some(V4), Some(V6), &DomainMode::OnlyIpv4).is_ok());
    let e = check_domain_ip(None, Some(V6), &DomainMode::OnlyIpv4).unwrap_err();
    assert!(format!("{e:#}").contains("no IPv4 hint"), "{e:#}");

    // OnlyIpv6: mirror image.
    assert_eq!(
        check_domain_ip(None, Some(V6), &DomainMode::OnlyIpv6).unwrap(),
        IpAddr::V6(V6)
    );
    assert!(check_domain_ip(Some(V4), Some(V6), &DomainMode::OnlyIpv6).is_ok());
    let e = check_domain_ip(Some(V4), None, &DomainMode::OnlyIpv6).unwrap_err();
    assert!(format!("{e:#}").contains("no IPv6 hint"), "{e:#}");

    // DualStack: prefer v4, fall back to v6, error when neither.
    assert_eq!(
        check_domain_ip(Some(V4), Some(V6), &DomainMode::DualStack).unwrap(),
        IpAddr::V4(V4)
    );
    assert_eq!(
        check_domain_ip(None, Some(V6), &DomainMode::DualStack).unwrap(),
        IpAddr::V6(V6)
    );
    let e = check_domain_ip(None, None, &DomainMode::DualStack).unwrap_err();
    assert!(format!("{e:#}").contains("no IP hints"), "{e:#}");
}

#[test]
fn check_response_ech_matrix() {
    let with_ech = https_res(Some(V4), Some(V6), Some(ECH_BYTES.to_vec()));
    let without_ech = https_res(Some(V4), Some(V6), None);

    // ECH required + present -> returned.
    let (ip, ech) = check_response(with_ech.clone(), &DomainMode::OnlyIpv4, true)
        .unwrap()
        .unwrap();
    assert_eq!(ip, IpAddr::V4(V4));
    assert_eq!(ech, Some(ECH_BYTES.to_vec()));

    // ECH required + absent -> error naming the missing config.
    let e = check_response(without_ech.clone(), &DomainMode::OnlyIpv4, true).unwrap_err();
    assert!(format!("{e:#}").contains("no ECH config"), "{e:#}");

    // ECH present but not required -> dropped.
    let (ip, ech) = check_response(with_ech, &DomainMode::OnlyIpv4, false)
        .unwrap()
        .unwrap();
    assert_eq!((ip, ech), (IpAddr::V4(V4), None));

    // ECH not required + absent -> still resolves.
    let out = check_response(without_ech, &DomainMode::OnlyIpv6, false).unwrap();
    assert_eq!(out, Some((IpAddr::V6(V6), None)));
}

#[test]
fn check_response_plain_records() {
    let resolved = DNSRes::Resolved {
        ip: IpAddr::V4(V4),
        expires_at: tokio::time::Instant::now() + Duration::from_secs(60),
    };
    assert_eq!(
        check_response(resolved, &DomainMode::OnlyIpv4, false).unwrap(),
        Some((IpAddr::V4(V4), None))
    );

    let const_res = DNSRes::ConstResolved { ip: IpAddr::V6(V6) };
    assert_eq!(
        check_response(const_res, &DomainMode::OnlyIpv6, false).unwrap(),
        Some((IpAddr::V6(V6), None))
    );

    // Pending / incorrect are not answers yet.
    assert_eq!(
        check_response(
            DNSRes::NonResolved {
                waker: Vec::new(),
                since: tokio::time::Instant::now()
            },
            &DomainMode::DualStack,
            false
        )
        .unwrap(),
        None
    );
    assert_eq!(
        check_response(
            DNSRes::Incorrect {
                since: tokio::time::Instant::now()
            },
            &DomainMode::DualStack,
            false
        )
        .unwrap(),
        None
    );
}
