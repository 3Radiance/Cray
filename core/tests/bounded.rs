use cray_core::bounded::{BoundedDashMap, BoundedMap, InsertError};

fn assert_send_sync<T: Send + Sync>() {}

// --- types ---

#[test]
fn map_types_are_send_sync() {
    assert_send_sync::<BoundedMap<String, String>>();
    assert_send_sync::<BoundedDashMap<String, String>>();
    assert_send_sync::<InsertError>();
}

#[test]
fn insert_evict_error_displays_and_converts() {
    assert_eq!(format!("{}", InsertError::Full), "map is full");
    let _: &dyn std::error::Error = &InsertError::Full;
    let any = anyhow::Error::from(InsertError::Full);
    assert!(any.to_string().contains("map is full"));
}

// --- BoundedMap ---

#[test]
fn map_insert_within_cap_ok() {
    let mut m = BoundedMap::new(2);
    assert_eq!(m.insert("a", 1), Ok(None));
    assert_eq!(m.insert("b", 2), Ok(None));
    assert_eq!(m.len(), 2);
    assert_eq!(m.get(&"a"), Some(&1));
}

#[test]
fn map_insert_over_cap_returns_pair_back() {
    let mut m = BoundedMap::new(2);
    m.insert("a", 1).unwrap();
    m.insert("b", 2).unwrap();

    // full + new key: pair handed back, map untouched
    assert_eq!(m.insert("c", 3), Err(("c", 3)));
    assert_eq!(m.len(), 2);
    assert_eq!(m.get(&"c"), None);
    assert_eq!(m.get(&"a"), Some(&1));
}

#[test]
fn map_insert_update_existing_when_full() {
    let mut m = BoundedMap::new(1);
    m.insert("a", 1).unwrap();

    // update of existing key is not an insert: no evict, old value out
    assert_eq!(m.insert("a", 2), Ok(Some(1)));
    assert_eq!(m.len(), 1);
    assert_eq!(m.get(&"a"), Some(&2));
}

#[test]
fn map_insert_evict_evicts_oldest_fifo() {
    let mut m = BoundedMap::new(2);
    m.insert_evict("a", 1).unwrap();
    m.insert_evict("b", 2).unwrap();

    // over cap: oldest ("a") evicted, never fails
    assert_eq!(m.insert_evict("c", 3), Ok(None));
    assert_eq!(m.len(), 2);
    assert_eq!(m.get(&"a"), None);
    assert_eq!(m.get(&"b"), Some(&2));
    assert_eq!(m.get(&"c"), Some(&3));
}

#[test]
fn map_insert_evict_update_existing_when_full_no_evict() {
    let mut m = BoundedMap::new(1);
    m.insert_evict("a", 1).unwrap();

    assert_eq!(m.insert_evict("a", 2), Ok(Some(1)));
    assert_eq!(m.len(), 1);
    assert_eq!(m.get(&"a"), Some(&2));
}

#[test]
fn map_remove_cleans_order_no_stale_evict() {
    let mut m = BoundedMap::new(2);
    m.insert("a", 1).unwrap();
    m.insert("b", 2).unwrap();
    assert_eq!(m.remove(&"a"), Some(1));

    // order is [b]; c fits without evict
    m.insert_evict("c", 3).unwrap();
    // order is [b, c]; d must evict b, not the stale a
    m.insert_evict("d", 4).unwrap();

    assert_eq!(m.get(&"a"), None);
    assert_eq!(m.get(&"b"), None);
    assert_eq!(m.get(&"c"), Some(&3));
    assert_eq!(m.get(&"d"), Some(&4));
    assert_eq!(m.len(), 2);
}

#[test]
fn map_remove_missing_is_none() {
    let mut m: BoundedMap<&str, i32> = BoundedMap::new(2);
    assert_eq!(m.remove(&"nope"), None);
}

#[test]
fn map_cap_zero_always_full() {
    let mut m: BoundedMap<&str, i32> = BoundedMap::new(0);
    assert_eq!(m.insert("a", 1), Err(("a", 1)));
    assert_eq!(m.insert_evict("a", 1), Err(InsertError::Full));
    assert_eq!(m.len(), 0);
}

// --- BoundedDashMap ---

#[test]
fn dash_insert_over_cap_returns_pair_back() {
    let m = BoundedDashMap::new(2);
    assert_eq!(m.insert("a", 1), Ok(None));
    assert_eq!(m.insert("b", 2), Ok(None));

    assert_eq!(m.insert("c", 3), Err(("c", 3)));
    assert_eq!(m.len(), 2);
    assert!(m.get(&"c").is_none());
}

#[test]
fn dash_insert_update_existing_when_full() {
    let m = BoundedDashMap::new(1);
    m.insert("a", 1).unwrap();

    assert_eq!(m.insert("a", 2), Ok(Some(1)));
    assert_eq!(m.len(), 1);
    assert_eq!(m.get(&"a").map(|r| *r), Some(2));
}

#[test]
fn dash_insert_evict_evicts_oldest_fifo() {
    let m = BoundedDashMap::new(2);
    m.insert_evict("a", 1).unwrap();
    m.insert_evict("b", 2).unwrap();

    assert_eq!(m.insert_evict("c", 3), Ok(None));
    assert_eq!(m.len(), 2);
    assert!(m.get(&"a").is_none());
    assert_eq!(m.get(&"b").map(|r| *r), Some(2));
    assert_eq!(m.get(&"c").map(|r| *r), Some(3));
}

#[test]
fn dash_remove_cleans_order_no_stale_evict() {
    let m = BoundedDashMap::new(2);
    m.insert("a", 1).unwrap();
    m.insert("b", 2).unwrap();
    assert_eq!(m.remove(&"a"), Some(("a", 1)));

    m.insert_evict("c", 3).unwrap();
    m.insert_evict("d", 4).unwrap();

    assert!(m.get(&"a").is_none());
    assert!(m.get(&"b").is_none());
    assert_eq!(m.get(&"c").map(|r| *r), Some(3));
    assert_eq!(m.get(&"d").map(|r| *r), Some(4));
    assert_eq!(m.len(), 2);
}

#[test]
fn dash_cap_zero_always_full() {
    let m: BoundedDashMap<&str, i32> = BoundedDashMap::new(0);
    assert_eq!(m.insert("a", 1), Err(("a", 1)));
    assert_eq!(m.insert_evict("a", 1), Err(InsertError::Full));
}

#[tokio::test]
async fn dash_concurrent_same_key_no_evict() {
    let m = std::sync::Arc::new(BoundedDashMap::new(4));
    let mut tasks = Vec::new();
    for i in 0..8u32 {
        let m = m.clone();
        tasks.push(tokio::spawn(async move {
            m.insert_evict("shared", i).unwrap();
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    // same key = updates only, never an evict
    assert_eq!(m.len(), 1);
    let v = *m.get(&"shared").unwrap();
    assert!((0..8u32).contains(&v));
}

#[tokio::test]
async fn dash_concurrent_distinct_keys_stays_within_cap() {
    // insert_evict is sync (no await inside): each call runs atomically,
    // so len never overshoots cap even under concurrency.
    let cap = 16;
    let m = std::sync::Arc::new(BoundedDashMap::new(cap));
    let mut tasks = Vec::new();
    for t in 0..4u32 {
        let m = m.clone();
        tasks.push(tokio::spawn(async move {
            for j in 0..50u32 {
                m.insert_evict(format!("t{t}-{j}"), j).unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    assert_eq!(m.len(), cap);
}
