use dashmap::{DashMap, Entry, iter::Iter};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertError {
    Full,
}

impl fmt::Display for InsertError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full => write!(f, "map is full"),
        }
    }
}

impl std::error::Error for InsertError {}

pub struct BoundedMap<K, V> {
    cap: usize,
    map: HashMap<K, V>,
    order: VecDeque<K>,
}

impl<K: Eq + Hash + Clone, V> BoundedMap<K, V> {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            map: HashMap::with_capacity(cap),
            order: VecDeque::new(),
        }
    }

    pub fn insert(&mut self, k: K, v: V) -> Result<Option<V>, (K, V)> {
        if !self.map.contains_key(&k) && self.map.len() >= self.cap {
            return Err((k, v));
        }
        if !self.map.contains_key(&k) {
            self.order.push_back(k.clone());
        }
        Ok(self.map.insert(k, v))
    }

    pub fn insert_evict(&mut self, k: K, v: V) -> Result<Option<V>, InsertError> {
        if !self.map.contains_key(&k) && self.map.len() >= self.cap {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            } else if let Some(old) = self.map.keys().next().cloned() {
                self.map.remove(&old);
            } else {
                return Err(InsertError::Full);
            }
        }
        if !self.map.contains_key(&k) {
            self.order.push_back(k.clone());
        }
        Ok(self.map.insert(k, v))
    }

    pub fn remove(&mut self, k: &K) -> Option<V> {
        if !self.map.contains_key(&k) {
            return None;
        }
        self.order.retain(|x| x != k);
        self.map.remove(&k)
    }

    pub fn contains_key(&self, k: &K) -> bool {
        self.map.contains_key(k)
    }

    pub fn get(&self, k: &K) -> Option<&V> {
        self.map.get(k)
    }
    pub fn len(&self) -> usize {
        self.map.len()
    }
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

pub struct BoundedDashMap<K, V> {
    cap: usize,
    map: DashMap<K, V>,
    order: Mutex<VecDeque<K>>,
    len: AtomicUsize,
}

impl<K: Eq + Hash + Clone + Send + Sync, V: Send + Sync> BoundedDashMap<K, V> {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            map: DashMap::with_capacity(cap),
            order: Mutex::new(VecDeque::new()),
            len: AtomicUsize::new(0),
        }
    }

    pub fn insert(&self, k: K, v: V) -> Result<Option<V>, (K, V)> {
        match self.map.entry(k) {
            Entry::Occupied(mut e) => Ok(Some(e.insert(v))),
            Entry::Vacant(e) => {
                if self
                    .len
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                        (n < self.cap).then_some(n + 1)
                    })
                    .is_err()
                {
                    return Err((e.into_key(), v));
                }
                let key = e.key().clone();
                e.insert(v);
                self.order
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_back(key);
                Ok(None)
            }
        }
    }

    pub fn insert_evict(&self, k: K, v: V) -> Result<Option<V>, InsertError> {
        loop {
            match self.map.entry(k.clone()) {
                Entry::Occupied(mut e) => return Ok(Some(e.insert(v))),
                Entry::Vacant(e) => {
                    match self
                        .len
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                            (n < self.cap).then_some(n + 1)
                        }) {
                        Ok(_) => {
                            let key = e.key().clone();
                            e.insert(v);
                            self.order
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push_back(key);
                            return Ok(None);
                        }
                        Err(_) => {
                            drop(e);
                            let mut evicted = false;
                            loop {
                                let old = {
                                    self.order
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .pop_front()
                                };
                                let Some(old) = old else { break };
                                if self.map.remove(&old).is_some() {
                                    self.len.fetch_sub(1, Ordering::SeqCst);
                                    evicted = true;
                                    break;
                                }
                            }
                            if !evicted {
                                let victim = self.map.iter().next().map(|e| e.key().clone());
                                match victim {
                                    None => {
                                        if self.cap == 0 {
                                            return Err(InsertError::Full);
                                        }
                                        std::thread::yield_now();
                                    }
                                    Some(victim) => {
                                        if self.map.remove(&victim).is_some() {
                                            self.len.fetch_sub(1, Ordering::SeqCst);
                                            evicted = true;
                                        }
                                    }
                                }
                            }
                            if !evicted {
                                continue;
                            }
                        }
                    }
                }
            }
        }
    }

    pub fn remove(&self, k: &K) -> Option<(K, V)> {
        let out = self.map.remove(k)?;
        self.order
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|x| x != k);
        self.len.fetch_sub(1, Ordering::SeqCst);
        Some(out)
    }

    pub fn contains_key<Q>(&self, k: &Q) -> bool
    where
        K: std::borrow::Borrow<Q>,
        Q: std::hash::Hash + Eq + ?Sized,
    {
        self.map.contains_key(k)
    }

    pub fn get(&self, k: &K) -> Option<dashmap::mapref::one::Ref<'_, K, V>> {
        self.map.get(k)
    }
    pub fn len(&self) -> usize {
        self.len.load(Ordering::SeqCst)
    }
    pub fn get_mut(&self, k: &K) -> Option<dashmap::mapref::one::RefMut<'_, K, V>> {
        self.map.get_mut(k)
    }
    pub fn retain(&self, mut f: impl FnMut(&K, &mut V) -> bool) {
        let mut removed = 0usize;
        self.map.retain(|k, v| {
            let keep = f(k, v);
            if !keep {
                removed += 1;
            }
            keep
        });
        if removed > 0 {
            self.len.fetch_sub(removed, Ordering::SeqCst);
            let map = &self.map;
            self.order
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|k| map.contains_key(k));
        }
    }

    pub fn remove_if(&self, k: &K, f: impl FnOnce(&K, &V) -> bool) -> Option<(K, V)> {
        let out = self.map.remove_if(k, f)?;
        self.order
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|x| x != k);
        self.len.fetch_sub(1, Ordering::SeqCst);
        Some(out)
    }
    pub fn is_empty(&self) -> bool {
        if self.len.load(Ordering::SeqCst) > 0 {
            false
        } else {
            true
        }
    }

    pub fn iter(&self) -> Iter<'_, K, V> {
        self.map.iter()
    }

    pub fn insert_if_absent(&self, k: K, v: V) -> Result<bool, InsertError> {
        match self.map.entry(k) {
            Entry::Occupied(_) => Ok(false),
            Entry::Vacant(e) => {
                if self
                    .len
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                        (n < self.cap).then_some(n + 1)
                    })
                    .is_err()
                {
                    return Err(InsertError::Full);
                }
                let key = e.key().clone();
                e.insert(v);
                self.order
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_back(key);
                Ok(true)
            }
        }
    }
}
