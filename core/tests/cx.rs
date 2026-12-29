use std::sync::Arc;

use cray_core::{Cx, Key, key};

#[test]
fn put_get_roundtrip() {
    let mut cx = Cx::default();
    cx.put(42u32);
    assert_eq!(cx.get::<u32>(), Some(Arc::new(42u32)));
}

#[test]
fn get_missing_is_none() {
    let cx = Cx::default();
    assert_eq!(cx.get::<u32>(), None);
}

#[test]
fn put_overwrites_same_type() {
    let mut cx = Cx::default();
    cx.put(1u32);
    cx.put(2u32);
    assert_eq!(cx.get::<u32>(), Some(Arc::new(2u32)));
}

#[test]
fn different_types_do_not_collide() {
    let mut cx = Cx::default();
    cx.put(42u32);
    cx.put("hello".to_string());
    assert_eq!(cx.get::<u32>(), Some(Arc::new(42u32)));
    assert_eq!(cx.get::<String>(), Some(Arc::new("hello".to_string())));
}

#[test]
fn named_roundtrip() {
    let mut cx = Cx::default();
    cx.put_named::<String>("tls.sni", "example.com".to_string());
    assert_eq!(
        cx.get_named::<String>("tls.sni"),
        Some(Arc::new("example.com".to_string()))
    );
    // wrong name → miss, even for the same type
    assert_eq!(cx.get_named::<String>("other"), None);
}

#[test]
fn named_and_unnamed_slots_are_distinct() {
    let mut cx = Cx::default();
    cx.put("plain".to_string());
    cx.put_named::<String>("tls.sni", "example.com".to_string());

    // same T, different slots: neither shadows the other
    assert_eq!(cx.get::<String>(), Some(Arc::new("plain".to_string())));
    assert_eq!(
        cx.get_named::<String>("tls.sni"),
        Some(Arc::new("example.com".to_string()))
    );
}

#[test]
fn two_names_same_type_coexist() {
    let mut cx = Cx::default();
    cx.put_named::<String>("tls.sni", "example.com".to_string());
    cx.put_named::<String>("http.host", "example.org".to_string());

    assert_eq!(
        cx.get_named::<String>("tls.sni"),
        Some(Arc::new("example.com".to_string()))
    );
    assert_eq!(
        cx.get_named::<String>("http.host"),
        Some(Arc::new("example.org".to_string()))
    );
}

#[test]
fn unnamed_slot_is_type_name_slot() {
    // put/get use key::<T>() == named slot under std::any::type_name
    let mut cx = Cx::default();
    cx.put(7u32);
    assert_eq!(
        cx.get_named::<u32>(std::any::type_name::<u32>()),
        Some(Arc::new(7u32))
    );
}

#[test]
fn key_equality_is_id_plus_name() {
    // same type, different names → different keys (routing works)
    assert_ne!(key::<String>(), Key::named::<String>("tls.sni"));
    // same type, same name → same key (requires/provides match)
    assert_eq!(
        Key::named::<String>("tls.sni"),
        Key::named::<String>("tls.sni")
    );
    assert_eq!(key::<String>(), key::<String>());
    // different types → different keys regardless of name
    assert_ne!(key::<String>(), key::<u32>());
}
