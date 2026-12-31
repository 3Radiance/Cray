//! Direct tests for the resolver's pure helpers: `build_msg` wire
//! construction and `read_response` answer interpretation, including
//! garbage input, id mismatches and error response codes.

use cray_layers::dns::maps::{DNSReq, DNSRes};
use cray_layers::dns::resolver::{build_msg, read_response};
use hickory_proto::op::{Message, OpCode, ResponseCode};
use hickory_proto::rr::Name;
use hickory_proto::rr::RData;
use hickory_proto::rr::Record;
use hickory_proto::rr::RecordType;
use hickory_proto::rr::rdata::svcb::{EchConfigList, IpHint, SvcParamKey, SvcParamValue};
use hickory_proto::rr::rdata::{A, AAAA, HTTPS, SVCB};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;
use tokio::time::Instant;

const ECH: [u8; 3] = [0xAA, 0xBB, 0xCC];

fn name() -> Name {
    Name::from_ascii("example.com.").unwrap()
}

fn response_with(records: Vec<Record>, code: ResponseCode) -> (Vec<u8>, u16) {
    let mut resp = Message::response(0x1234, OpCode::Query);
    resp.add_answers(records);
    resp.metadata.response_code = code;
    (resp.to_vec().unwrap(), 0x1234)
}

fn assert_expiry_about(expires_at: Instant, ttl_secs: u32) {
    let now = Instant::now();
    assert!(
        expires_at > now + Duration::from_secs(u64::from(ttl_secs) - 2)
            && expires_at <= now + Duration::from_secs(u64::from(ttl_secs) + 1),
        "expiry should be ~{ttl_secs}s ahead"
    );
}

// --- build_msg ---------------------------------------------------------------

#[test]
fn build_msg_roundtrips_all_types_with_rd() {
    for (req, qtype) in [
        (
            DNSReq::A {
                domain: "example.com.".into(),
            },
            RecordType::A,
        ),
        (
            DNSReq::AAAA {
                domain: "example.com.".into(),
            },
            RecordType::AAAA,
        ),
        (
            DNSReq::HTTPS {
                domain: "example.com.".into(),
            },
            RecordType::HTTPS,
        ),
    ] {
        let wire = build_msg(&req).unwrap();
        let msg = Message::from_vec(&wire).unwrap();
        assert!(msg.metadata.recursion_desired, "RD must be set");
        assert_eq!(msg.queries.len(), 1);
        assert_eq!(msg.queries[0].query_type(), qtype);
        assert_eq!(msg.queries[0].name(), &name());
        assert_eq!(msg.queries[0].query_class().to_string(), "IN");
    }
}

#[test]
fn build_msg_domain_without_trailing_dot_is_fqdn_on_wire() {
    let wire = build_msg(&DNSReq::A {
        domain: "example.com".into(),
    })
    .unwrap();
    let msg = Message::from_vec(&wire).unwrap();
    assert_eq!(msg.queries[0].name().to_string(), "example.com.");
}

#[test]
fn build_msg_rejects_overlong_label() {
    let bad = format!("{}.example.", "a".repeat(64));
    assert!(build_msg(&DNSReq::A { domain: bad }).is_err());
}

// --- read_response: happy paths ----------------------------------------------

#[test]
fn read_response_a() {
    let (wire, id) = response_with(
        vec![Record::from_rdata(
            name(),
            300,
            RData::A(A::new(93, 184, 215, 14)),
        )],
        ResponseCode::NoError,
    );
    match read_response(&wire, id).unwrap() {
        DNSRes::Resolved { ip, expires_at } => {
            assert_eq!(ip, IpAddr::V4(Ipv4Addr::new(93, 184, 215, 14)));
            assert_expiry_about(expires_at, 300);
        }
        other => panic!("expected Resolved, got {other:?}"),
    }
}

#[test]
fn read_response_aaaa() {
    let (wire, id) = response_with(
        vec![Record::from_rdata(
            name(),
            60,
            RData::AAAA(AAAA::new(0x2606, 0x2800, 0x220, 0, 0, 0, 0, 0x1)),
        )],
        ResponseCode::NoError,
    );
    match read_response(&wire, id).unwrap() {
        DNSRes::Resolved { ip, expires_at } => {
            assert_eq!(ip.to_string(), "2606:2800:220::1");
            assert_expiry_about(expires_at, 60);
        }
        other => panic!("expected Resolved, got {other:?}"),
    }
}

#[test]
fn read_response_https_with_hints_and_ech() {
    let params = vec![
        (
            SvcParamKey::Ipv4Hint,
            SvcParamValue::Ipv4Hint(IpHint(vec![A(Ipv4Addr::new(162, 159, 137, 85))])),
        ),
        (
            SvcParamKey::EchConfigList,
            SvcParamValue::EchConfigList(EchConfigList(ECH.to_vec())),
        ),
        (
            SvcParamKey::Ipv6Hint,
            SvcParamValue::Ipv6Hint(IpHint(vec![AAAA(Ipv6Addr::from([
                0x26, 0x06, 0x47, 0x00, 0x07, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x08, 0xa5,
            ]))])),
        ),
    ];
    let (wire, id) = response_with(
        vec![Record::from_rdata(
            name(),
            1664,
            RData::HTTPS(HTTPS(SVCB::new(1, Name::root(), params))),
        )],
        ResponseCode::NoError,
    );
    match read_response(&wire, id).unwrap() {
        DNSRes::ResolvedHTTPS {
            ip4,
            ip6,
            ech,
            expires_at,
        } => {
            assert_eq!(ip4, Some(Ipv4Addr::new(162, 159, 137, 85)));
            assert_eq!(
                ip6.map(|v| v.to_string()).as_deref(),
                Some("2606:4700:700::8a5")
            );
            assert_eq!(ech, Some(ECH.to_vec()));
            assert_expiry_about(expires_at, 1664);
        }
        other => panic!("expected ResolvedHTTPS, got {other:?}"),
    }
}

#[test]
fn read_response_skips_unrelated_records_to_first_usable() {
    // CNAME first, A second: the A record is what counts.
    let (wire, id) = response_with(
        vec![
            Record::from_rdata(
                name(),
                300,
                RData::CNAME(hickory_proto::rr::rdata::CNAME(
                    Name::from_ascii("alias.example.net.").unwrap(),
                )),
            ),
            Record::from_rdata(name(), 120, RData::A(A::new(192, 0, 2, 9))),
        ],
        ResponseCode::NoError,
    );
    match read_response(&wire, id).unwrap() {
        DNSRes::Resolved { ip, .. } => assert_eq!(ip, IpAddr::V4(Ipv4Addr::new(192, 0, 2, 9))),
        other => panic!("expected Resolved, got {other:?}"),
    }
}

// --- read_response: error/response-code paths --------------------------------

#[test]
fn read_response_empty_noerror_is_incorrect() {
    let (wire, id) = response_with(vec![], ResponseCode::NoError);
    assert!(matches!(
        read_response(&wire, id).unwrap(),
        DNSRes::Incorrect { .. }
    ));
}

#[test]
fn read_response_nxdomain_is_incorrect() {
    let (wire, id) = response_with(vec![], ResponseCode::NXDomain);
    assert!(matches!(
        read_response(&wire, id).unwrap(),
        DNSRes::Incorrect { .. }
    ));
}

#[test]
fn read_response_servfail_is_retryable_nonresolved() {
    let (wire, id) = response_with(vec![], ResponseCode::ServFail);
    assert!(matches!(
        read_response(&wire, id).unwrap(),
        DNSRes::NonResolved { .. }
    ));
}

#[test]
fn read_response_garbage_is_err() {
    assert!(read_response(&[0xDE, 0xAD, 0xBE, 0xEF], 0x1234).is_err());
    assert!(read_response(&[], 0x1234).is_err());
}

#[test]
fn read_response_id_mismatch_is_err() {
    let (wire, _) = response_with(
        vec![Record::from_rdata(
            name(),
            300,
            RData::A(A::new(192, 0, 2, 1)),
        )],
        ResponseCode::NoError,
    );
    let e = read_response(&wire, 0x9999).unwrap_err();
    assert!(format!("{e:#}").contains("id mismatch"), "{e:#}");
}
