use dashmap::DashMap;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::sync::Mutex;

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
}

pub struct BoundedDashMap<K, V> {
    cap: usize,
    map: DashMap<K, V>,
    order: Mutex<VecDeque<K>>,
}

impl<K: Eq + Hash + Clone + Send + Sync, V: Send + Sync> BoundedDashMap<K, V> {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            map: DashMap::with_capacity(cap),
            order: Mutex::new(VecDeque::new()),
        }
    }

    pub fn insert(&self, k: K, v: V) -> Result<Option<V>, (K, V)> {
        if !self.map.contains_key(&k) && self.map.len() >= self.cap {
            return Err((k, v));
        }
        if !self.map.contains_key(&k) {
            self.order.lock().unwrap().push_back(k.clone());
        }
        Ok(self.map.insert(k, v))
    }

    pub fn insert_evict(&self, k: K, v: V) -> Result<Option<V>, InsertError> {
        if !self.map.contains_key(&k) && self.map.len() >= self.cap {
            if let Some(old) = self.order.lock().unwrap().pop_front() {
                self.map.remove(&old);
            } else if let Some(e) = self.map.iter().next() {
                let victim = e.key().clone();
                drop(e);
                self.map.remove(&victim);
            } else {
                return Err(InsertError::Full);
            }
        }
        if !self.map.contains_key(&k) {
            self.order.lock().unwrap().push_back(k.clone());
        }
        Ok(self.map.insert(k, v))
    }

    pub fn remove(&self, k: &K) -> Option<(K, V)> {
        if !self.map.contains_key(&k) {
            return None;
        }
        self.order.lock().unwrap().retain(|x| x != k);
        self.map.remove(&k)
    }

    pub fn get(&self, k: &K) -> Option<dashmap::mapref::one::Ref<'_, K, V>> {
        self.map.get(k)
    }
    pub fn len(&self) -> usize {
        self.map.len()
    }
    pub fn get_mut(&self, k: &K) -> Option<dashmap::mapref::one::RefMut<'_, K, V>> {
        self.map.get_mut(k)
    }
    pub fn retain(&self, mut f: impl FnMut(&K, &mut V) -> bool) {
        self.map.retain(|k, v| f(k, v));
        let map = &self.map;
        self.order.lock().unwrap().retain(|k| map.contains_key(k));
    }

    pub fn remove_if(&self, k: &K, f: impl FnOnce(&K, &V) -> bool) -> Option<(K, V)> {
        let out = self.map.remove_if(k, f)?;
        self.order.lock().unwrap().retain(|x| x != k);
        Some(out)
    }
}
