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

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn dash_mt_distinct_keys_no_loss() {
    // Strict property that holds under any race:
    // the evict path is pop+insert (net zero), nothing can decrement len,
    // so the total is always >= cap. The upper bound cannot be pinned
    // strictly: the len-check -> insert window overshoots by up to the
    // number of racing threads, that's the documented approximate cap.
    const WORKERS: usize = 8;
    const CAP: usize = 64;
    let m = std::sync::Arc::new(BoundedDashMap::new(CAP));
    let mut tasks = Vec::new();
    for t in 0..WORKERS as u32 {
        let m = m.clone();
        tasks.push(tokio::spawn(async move {
            for j in 0..100u32 {
                m.insert_evict(format!("t{t}-{j}"), j).unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    let len = m.len();
    assert!(len >= CAP, "len {len} < cap {CAP}: entries lost");
}

// Check-then-act race catcher for insert_evict.
// Currently FAILS, and that's expected: the window between the len-check
// and map.insert is not locked, so barrier-aligned threads all fly into
// it at once and punch through the cap. Once the window is closed
// (semaphore/atomic slots), the test goes green on its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn dash_mt_race_check_then_act_overshoots_cap() {
    use std::sync::Arc;
    use tokio::sync::Barrier;

    const WORKERS: usize = 8;
    const CAP: usize = 8;
    const ITERS: usize = 100;

    for iter in 0..ITERS {
        let m = Arc::new(BoundedDashMap::new(CAP));
        let barrier = Arc::new(Barrier::new(WORKERS));
        let mut tasks = Vec::new();
        for t in 0..WORKERS as u32 {
            let (m, barrier) = (m.clone(), barrier.clone());
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                // 20 distinct keys: plenty of race windows, overshoot near-guaranteed
                for j in 0..20u32 {
                    m.insert_evict(format!("i{iter}-t{t}-{j}"), j).unwrap();
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }

        let len = m.len();
        assert_eq!(
            len, CAP,
            "iter {iter}: check-then-act race punched through the cap: len {len} != {CAP}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dash_mt_concurrent_same_key_insert_keeps_len_exact() {
    use std::sync::Arc;
    use tokio::sync::Barrier;

    const WORKERS: usize = 8;
    let m = Arc::new(BoundedDashMap::new(4));
    let barrier = Arc::new(Barrier::new(WORKERS));
    let mut tasks = Vec::new();
    for _ in 0..WORKERS {
        let (m, barrier) = (m.clone(), barrier.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            // Hammer the SAME key from every worker: updates must not
            // inflate or deflate the slot accounting.
            for j in 0..50u32 {
                m.insert("shared".to_string(), j).unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    assert_eq!(m.len(), 1, "same-key updates must keep len == 1");
    assert!(m.get(&"shared".to_string()).is_some());

    // Cap accounting must still be intact afterwards: exactly cap-1
    // more distinct keys fit, the next one is rejected.
    for i in 0..3u32 {
        assert!(
            m.insert(format!("k{i}"), i).is_ok(),
            "distinct key {i} must fit"
        );
    }
    assert_eq!(m.len(), 4);
    assert!(
        m.insert("overflow".to_string(), 99).is_err(),
        "cap must still be enforced"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dash_mt_insert_evict_spam_never_exceeds_cap() {
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Barrier;

    const CAP: usize = 16;
    const WORKERS: usize = 8;
    const PER_WORKER: usize = 200;

    let m = Arc::new(BoundedDashMap::new(CAP));
    let barrier = Arc::new(Barrier::new(WORKERS));
    let mut all_keys = Vec::new();
    for t in 0..WORKERS {
        for j in 0..PER_WORKER {
            all_keys.push(format!("w{t}-{j}"));
        }
    }

    let mut tasks = Vec::new();
    for t in 0..WORKERS {
        let (m, barrier) = (m.clone(), barrier.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            for j in 0..PER_WORKER {
                m.insert_evict(format!("w{t}-{j}"), j).unwrap();
            }
        }));
    }

    tokio::time::timeout(Duration::from_secs(15), async move {
        for t in tasks {
            t.await.unwrap();
        }
    })
    .await
    .expect("insert_evict spam deadlocked");

    assert_eq!(m.len(), CAP, "evicting inserts must pin len at the cap");
    let present = all_keys.iter().filter(|k| m.contains_key(*k)).count();
    assert_eq!(
        present, CAP,
        "accounted len and actual keys in map must agree"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dash_mt_insert_evict_same_key_keeps_len_exact() {
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Barrier;

    const WORKERS: usize = 8;

    let m = Arc::new(BoundedDashMap::new(4));
    let barrier = Arc::new(Barrier::new(WORKERS));
    let mut tasks = Vec::new();
    for _ in 0..WORKERS {
        let (m, barrier) = (m.clone(), barrier.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            for j in 0..100u32 {
                m.insert_evict("shared".to_string(), j).unwrap();
            }
        }));
    }

    tokio::time::timeout(Duration::from_secs(15), async move {
        for t in tasks {
            t.await.unwrap();
        }
    })
    .await
    .expect("same-key insert_evict spam deadlocked");

    assert_eq!(m.len(), 1, "same-key evict updates must keep len == 1");
    assert!(m.get(&"shared".to_string()).is_some());

    for i in 0..3u32 {
        m.insert_evict(format!("k{i}"), i).unwrap();
    }
    assert_eq!(m.len(), 4);
    m.insert_evict("overflow".to_string(), 99).unwrap();
    assert_eq!(m.len(), 4, "eviction must swap one key, not grow past cap");
}

#[test]
fn dash_insert_if_absent_caps_and_never_overwrites() {
    let m = BoundedDashMap::new(2);
    assert_eq!(m.insert_if_absent("a", 1), Ok(true));
    assert_eq!(m.insert_if_absent("a", 99), Ok(false));
    assert_eq!(m.get(&"a").map(|v| *v), Some(1));
    assert_eq!(m.len(), 1);

    assert_eq!(m.insert_if_absent("b", 2), Ok(true));
    assert_eq!(m.insert_if_absent("c", 3), Err(InsertError::Full));
    assert_eq!(m.len(), 2);
    assert!(m.get(&"c").is_none());

    assert_eq!(m.remove(&"a").map(|(_, v)| v), Some(1));
    assert_eq!(m.len(), 1);
    assert_eq!(m.insert_if_absent("c", 3), Ok(true));
    assert_eq!(m.len(), 2);
}

#[test]
fn dash_insert_if_absent_retain_keeps_len_and_frees_slots() {
    let m = BoundedDashMap::new(3);
    for i in 0..3u32 {
        assert_eq!(m.insert_if_absent(i, i), Ok(true));
    }
    assert_eq!(m.insert_if_absent(9, 9), Err(InsertError::Full));

    m.retain(|_, v| *v % 2 == 0);
    assert_eq!(m.len(), 2);
    assert_eq!(m.iter().count(), 2);
    assert!(m.contains_key(&0));
    assert!(m.contains_key(&2));
    assert!(!m.contains_key(&1));

    assert_eq!(m.insert_if_absent(9, 9), Ok(true));
    assert_eq!(m.len(), 3);
    assert!(m.contains_key(&9));
}

/// The victim picked for eviction gets deleted by a concurrent `remove`
/// between the `order` pop and the `map.remove(&old)` check. The evict
/// loop must skip the dead victim and terminate — neither spin forever
/// nor report `Full` for a slot somebody else already freed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dash_mt_insert_evict_victim_removed_concurrently_terminates() {
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Barrier;

    const CAP: usize = 8;
    const INSERTERS: usize = 4;
    const PER_WORKER: usize = 100;

    let m = Arc::new(BoundedDashMap::new(CAP));
    let mut candidates: Vec<String> = Vec::new();
    for i in 0..CAP {
        let k = format!("seed-{i}");
        m.insert(k.clone(), i).unwrap();
        candidates.push(k);
    }
    for t in 0..INSERTERS {
        for j in 0..PER_WORKER {
            candidates.push(format!("n{t}-{j}"));
        }
    }

    let barrier = Arc::new(Barrier::new(INSERTERS + 1));
    let mut tasks = Vec::new();

    // Remover: sweeps every candidate key over and over, deleting victims
    // (and fresh inserts) right under the evicting inserters.
    {
        let (m, barrier, candidates) = (m.clone(), barrier.clone(), candidates.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            for _ in 0..50 {
                for k in &candidates {
                    m.remove(k);
                }
                tokio::task::yield_now().await;
            }
        }));
    }

    for t in 0..INSERTERS {
        let (m, barrier) = (m.clone(), barrier.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            for j in 0..PER_WORKER {
                m.insert_evict(format!("n{t}-{j}"), j).unwrap();
            }
        }));
    }

    tokio::time::timeout(Duration::from_secs(15), async move {
        for t in tasks {
            t.await.unwrap();
        }
    })
    .await
    .expect("insert_evict hung on a concurrently removed victim");

    assert!(m.len() <= CAP, "len {} must not exceed cap {CAP}", m.len());
    let present = candidates.iter().filter(|k| m.contains_key(*k)).count();
    assert_eq!(
        present,
        m.len(),
        "accounted len and actual keys in map must agree after concurrent removes"
    );
}
